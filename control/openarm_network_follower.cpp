// Copyright 2025 Enactic, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// ============================================================================
// openarm_network_follower
// ----------------------------------------------------------------------------
// A bimanual OpenArm follower that takes absolute joint-position targets over
// UDP instead of mirroring a physical leader arm.  It reuses the shipped
// ROLE_FOLLOWER control path (``Control::unilateral_step`` — MIT position
// control via the Damiao motors' onboard PD) unchanged; the ONLY difference
// from ``openarm_unilateral_control`` is the reference source: where that
// binary's AdminThread copies the leader's measured joints into the follower's
// references, this binary writes the UDP-received joint targets into them, and
// streams the follower's measured state back over UDP.
//
// It pairs with the Python ``OpenArmNetworkClient`` (robot-server); the wire
// format below matches ``robot_server/hardware/robots/openarm_wire.py``
// byte-for-byte (little-endian, packed).
//
// Canonical 16-vector: [L_joint1..7, L_grip, R_joint1..7, R_grip].
//
// Run (from a dir containing config/follower.yaml):
//   ./openarm_network_follower <left_urdf> <right_urdf> \
//        [left_can=can0] [right_can=can1] \
//        [cmd_port=6001] [state_host=127.0.0.1] [state_port=6002]
// ============================================================================

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <controller/control.hpp>
#include <controller/dynamics.hpp>
#include <cstring>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <openarm/can/socket/openarm.hpp>
#include <openarm_port/openarm_init.hpp>
#include <periodic_timer_thread.hpp>
#include <robot_state.hpp>
#include <string>
#include <thread>
#include <vector>
#include <yamlloader.hpp>

// ----------------------------------------------------------------------------
// Wire protocol (must match openarm_wire.py)
// ----------------------------------------------------------------------------
namespace wire {
constexpr uint32_t MAGIC = 0x0A1B0C2D;
constexpr uint8_t VERSION = 1;
constexpr uint8_t TYPE_CMD = 0x01;
constexpr uint8_t TYPE_STATE = 0x02;
constexpr int NUM_VALUES = 16;  // 7 arm + 1 gripper, per arm, both arms

constexpr uint16_t FLAG_ENABLE = 1u << 0;
constexpr uint16_t FLAG_ESTOP = 1u << 1;
constexpr uint16_t FLAG_HOME = 1u << 2;

#pragma pack(push, 1)
struct CmdHeader {
    uint32_t magic;
    uint8_t ver;
    uint8_t type;
    uint32_t seq;
    uint64_t t_us;
    uint16_t flags;
};
struct StateHeader {
    uint32_t magic;
    uint8_t ver;
    uint8_t type;
    uint32_t seq;
    uint64_t t_us;
};
#pragma pack(pop)

constexpr size_t CMD_SIZE = sizeof(CmdHeader) + NUM_VALUES * sizeof(double);           // 148
constexpr size_t STATE_SIZE = sizeof(StateHeader) + 3 * NUM_VALUES * sizeof(double) + sizeof(uint16_t);  // 404

struct Command {
    uint32_t seq;
    uint16_t flags;
    double targets[NUM_VALUES];
};

// Returns true on a well-formed command datagram.
inline bool parse_command(const uint8_t *data, size_t len, Command &out) {
    if (len < CMD_SIZE) return false;
    CmdHeader h;
    std::memcpy(&h, data, sizeof(h));
    if (h.magic != MAGIC || h.type != TYPE_CMD) return false;
    out.seq = h.seq;
    out.flags = h.flags;
    std::memcpy(out.targets, data + sizeof(CmdHeader), NUM_VALUES * sizeof(double));
    return true;
}

// Pack a state datagram. q/dq/tau must each have NUM_VALUES entries.
inline size_t pack_state(uint8_t *buf, uint32_t seq, uint64_t t_us, uint16_t status,
                         const double *q, const double *dq, const double *tau) {
    StateHeader h{MAGIC, VERSION, TYPE_STATE, seq, t_us};
    size_t off = 0;
    std::memcpy(buf + off, &h, sizeof(h));
    off += sizeof(h);
    std::memcpy(buf + off, q, NUM_VALUES * sizeof(double));
    off += NUM_VALUES * sizeof(double);
    std::memcpy(buf + off, dq, NUM_VALUES * sizeof(double));
    off += NUM_VALUES * sizeof(double);
    std::memcpy(buf + off, tau, NUM_VALUES * sizeof(double));
    off += NUM_VALUES * sizeof(double);
    std::memcpy(buf + off, &status, sizeof(status));
    off += sizeof(status);
    return off;
}
}  // namespace wire

// ----------------------------------------------------------------------------
// Globals for signal handling
// ----------------------------------------------------------------------------
static std::atomic<bool> keep_running(true);
static void signal_handler(int sig) {
    if (sig == SIGINT) {
        std::cout << "\nCtrl+C — shutting down network follower..." << std::endl;
        keep_running = false;
    }
}

// ----------------------------------------------------------------------------
// Control thread: one per arm, calls the shipped unilateral follower step.
// ----------------------------------------------------------------------------
class FollowerArmThread : public PeriodicTimerThread {
public:
    FollowerArmThread(Control *control, std::atomic<bool> *estop, double hz)
        : PeriodicTimerThread(hz), control_(control), estop_(estop) {}

protected:
    void before_start() override {
        PeriodicTimerThread::before_start();
        std::cout << "follower control thread start" << std::endl;
    }
    void after_stop() override { std::cout << "follower control thread stop" << std::endl; }
    void on_timer() override {
        if (estop_->load()) return;  // frozen: stop commanding (motors disabled in main)
        control_->unilateral_step();
    }

private:
    Control *control_;
    std::atomic<bool> *estop_;
};

// ----------------------------------------------------------------------------
// Shared latest-command state (written by the UDP RX thread, read by main loop)
// ----------------------------------------------------------------------------
struct NetTargets {
    std::mutex mtx;
    double targets[wire::NUM_VALUES] = {0};
    bool have_target = false;
    std::chrono::steady_clock::time_point last_rx{};
    std::atomic<bool> estop{false};
    std::atomic<uint32_t> last_seq{0};
};

int main(int argc, char **argv) {
    try {
        std::signal(SIGINT, signal_handler);

        if (argc < 3) {
            std::cerr << "Usage: " << argv[0]
                      << " <left_urdf> <right_urdf> [left_can=can0] [right_can=can1]"
                         " [cmd_port=6001] [state_host=127.0.0.1] [state_port=6002]"
                      << std::endl;
            return 1;
        }
        std::string left_urdf = argv[1];
        std::string right_urdf = argv[2];
        std::string left_can = (argc >= 4) ? argv[3] : "can0";
        std::string right_can = (argc >= 5) ? argv[4] : "can1";
        int cmd_port = (argc >= 6) ? std::stoi(argv[5]) : 6001;
        std::string state_host = (argc >= 7) ? argv[6] : "127.0.0.1";
        int state_port = (argc >= 8) ? std::stoi(argv[7]) : 6002;

        for (const auto &p : {left_urdf, right_urdf}) {
            if (!std::filesystem::exists(p)) {
                std::cerr << "[ERROR] URDF not found: " << p << std::endl;
                return 1;
            }
        }

        const std::string root_link = "openarm_body_link0";

        // --- Dynamics (constructed for API parity; the unilateral follower
        //     path uses the motors' onboard PD, so gravity comp is not applied
        //     here — see file header). ---
        Dynamics left_dyn(left_urdf, root_link, "openarm_left_hand");
        left_dyn.Init();
        Dynamics right_dyn(right_urdf, root_link, "openarm_right_hand");
        right_dyn.Init();

        std::cout << "=== Initializing LEFT OpenArm (" << left_can << ") ===" << std::endl;
        openarm::can::socket::OpenArm *left_arm =
            openarm_init::OpenArmInitializer::initialize_openarm(left_can, true);
        std::cout << "=== Initializing RIGHT OpenArm (" << right_can << ") ===" << std::endl;
        openarm::can::socket::OpenArm *right_arm =
            openarm_init::OpenArmInitializer::initialize_openarm(right_can, true);

        size_t l_arm_n = left_arm->get_arm().get_motors().size();
        size_t l_hand_n = left_arm->get_gripper().get_motors().size();
        size_t r_arm_n = right_arm->get_arm().get_motors().size();
        size_t r_hand_n = right_arm->get_gripper().get_motors().size();
        std::cout << "left  arm/hand motors : " << l_arm_n << "/" << l_hand_n << std::endl;
        std::cout << "right arm/hand motors : " << r_arm_n << "/" << r_hand_n << std::endl;

        auto left_state = std::make_shared<RobotSystemState>(l_arm_n, l_hand_n);
        auto right_state = std::make_shared<RobotSystemState>(r_arm_n, r_hand_n);

        Control control_left(left_arm, &left_dyn, &left_dyn, left_state, 1.0 / FREQUENCY,
                             ROLE_FOLLOWER, "left_arm", l_arm_n, l_hand_n);
        Control control_right(right_arm, &right_dyn, &right_dyn, right_state, 1.0 / FREQUENCY,
                              ROLE_FOLLOWER, "right_arm", r_arm_n, r_hand_n);

        // Follower gains (shared by both arms) from config/follower.yaml.
        YamlLoader fcfg("config/follower.yaml");
        auto Kp = fcfg.get_vector("FollowerArmParam", "Kp");
        auto Kd = fcfg.get_vector("FollowerArmParam", "Kd");
        auto Fc = fcfg.get_vector("FollowerArmParam", "Fc");
        auto kk = fcfg.get_vector("FollowerArmParam", "k");
        auto Fv = fcfg.get_vector("FollowerArmParam", "Fv");
        auto Fo = fcfg.get_vector("FollowerArmParam", "Fo");
        control_left.SetParameter(Kp, Kd, Fc, kk, Fv, Fo);
        control_right.SetParameter(Kp, Kd, Fc, kk, Fv, Fo);

        // Home both arms to the known initial posture before accepting targets.
        std::cout << "Homing both arms..." << std::endl;
        std::thread hl(&Control::AdjustPosition, &control_left);
        std::thread hr(&Control::AdjustPosition, &control_right);
        hl.join();
        hr.join();

        // Seed references = current measured, so each arm HOLDS until the first
        // UDP target arrives (never snaps to zero on start-up).
        left_state->arm_state().set_all_references(left_state->arm_state().get_all_responses());
        left_state->hand_state().set_all_references(left_state->hand_state().get_all_responses());
        right_state->arm_state().set_all_references(right_state->arm_state().get_all_responses());
        right_state->hand_state().set_all_references(right_state->hand_state().get_all_responses());

        NetTargets net;
        const auto staleness_freeze = std::chrono::milliseconds(300);

        // --- UDP RX socket ---
        int rx_fd = socket(AF_INET, SOCK_DGRAM, 0);
        if (rx_fd < 0) { std::cerr << "socket() failed" << std::endl; return 1; }
        int reuse = 1;
        setsockopt(rx_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        timeval tv{0, 200000};  // 200 ms recv timeout so the thread can exit
        setsockopt(rx_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        sockaddr_in rx_addr{};
        rx_addr.sin_family = AF_INET;
        rx_addr.sin_addr.s_addr = INADDR_ANY;
        rx_addr.sin_port = htons(static_cast<uint16_t>(cmd_port));
        if (bind(rx_fd, reinterpret_cast<sockaddr *>(&rx_addr), sizeof(rx_addr)) < 0) {
            std::cerr << "bind() failed on cmd_port " << cmd_port << std::endl;
            return 1;
        }

        // --- UDP TX socket ---
        int tx_fd = socket(AF_INET, SOCK_DGRAM, 0);
        sockaddr_in tx_addr{};
        tx_addr.sin_family = AF_INET;
        tx_addr.sin_port = htons(static_cast<uint16_t>(state_port));
        inet_pton(AF_INET, state_host.c_str(), &tx_addr.sin_addr);

        // --- RX thread: parse commands → shared targets ---
        std::thread rx_thread([&]() {
            std::vector<uint8_t> buf(wire::CMD_SIZE + 64);
            while (keep_running) {
                ssize_t n = recvfrom(rx_fd, buf.data(), buf.size(), 0, nullptr, nullptr);
                if (n <= 0) continue;  // timeout or error
                wire::Command cmd;
                if (!wire::parse_command(buf.data(), static_cast<size_t>(n), cmd)) continue;
                if (cmd.flags & wire::FLAG_ESTOP) {
                    net.estop.store(true);
                    continue;
                }
                std::lock_guard<std::mutex> lk(net.mtx);
                std::memcpy(net.targets, cmd.targets, sizeof(net.targets));
                net.have_target = true;
                net.last_rx = std::chrono::steady_clock::now();
                net.last_seq.store(cmd.seq);
            }
        });

        // --- Apply thread: push targets → references at control rate ---
        // Split canonical 16-vec: L_arm[0:7] L_grip[7] R_arm[8:15] R_grip[15].
        std::thread apply_thread([&]() {
            const auto period = std::chrono::microseconds(2000);  // 500 Hz
            while (keep_running) {
                auto t0 = std::chrono::steady_clock::now();
                double local[wire::NUM_VALUES];
                bool have;
                std::chrono::steady_clock::time_point last;
                {
                    std::lock_guard<std::mutex> lk(net.mtx);
                    std::memcpy(local, net.targets, sizeof(local));
                    have = net.have_target;
                    last = net.last_rx;
                }
                bool stale = have && (std::chrono::steady_clock::now() - last) > staleness_freeze;
                if (have && !stale && !net.estop.load()) {
                    std::vector<JointState> l_arm(l_arm_n), r_arm(r_arm_n);
                    std::vector<JointState> l_hand(l_hand_n), r_hand(r_hand_n);
                    for (size_t i = 0; i < l_arm_n; ++i) l_arm[i].position = local[i];        // 0..6
                    if (l_hand_n > 0) l_hand[0].position = local[7];                          // 7
                    for (size_t i = 0; i < r_arm_n; ++i) r_arm[i].position = local[8 + i];    // 8..14
                    if (r_hand_n > 0) r_hand[0].position = local[15];                         // 15
                    left_state->arm_state().set_all_references(l_arm);
                    left_state->hand_state().set_all_references(l_hand);
                    right_state->arm_state().set_all_references(r_arm);
                    right_state->hand_state().set_all_references(r_hand);
                }
                // stale/no-target → leave references at their last value (arms hold).
                std::this_thread::sleep_until(t0 + period);
            }
        });

        // --- TX thread: stream measured state back at ~200 Hz ---
        std::thread tx_thread([&]() {
            const auto period = std::chrono::milliseconds(5);
            uint32_t seq = 0;
            std::vector<uint8_t> buf(wire::STATE_SIZE);
            while (keep_running) {
                auto t0 = std::chrono::steady_clock::now();
                double q[wire::NUM_VALUES] = {0}, dq[wire::NUM_VALUES] = {0}, tau[wire::NUM_VALUES] = {0};
                auto lr = left_state->get_all_responses();    // 7 arm + 1 hand
                auto rr = right_state->get_all_responses();
                for (size_t i = 0; i < lr.size() && i < 8; ++i) {
                    q[i] = lr[i].position;
                    dq[i] = lr[i].velocity;
                    tau[i] = lr[i].effort;
                }
                for (size_t i = 0; i < rr.size() && i < 8; ++i) {
                    q[8 + i] = rr[i].position;
                    dq[8 + i] = rr[i].velocity;
                    tau[8 + i] = rr[i].effort;
                }
                uint16_t status = net.estop.load() ? wire::FLAG_ESTOP : wire::FLAG_ENABLE;
                uint64_t t_us = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now().time_since_epoch())
                        .count());
                size_t len = wire::pack_state(buf.data(), seq++, t_us, status, q, dq, tau);
                sendto(tx_fd, buf.data(), len, 0, reinterpret_cast<sockaddr *>(&tx_addr),
                       sizeof(tx_addr));
                std::this_thread::sleep_until(t0 + period);
            }
        });

        // --- Control threads (the shipped follower step) ---
        FollowerArmThread lt(&control_left, &net.estop, FREQUENCY);
        FollowerArmThread rt(&control_right, &net.estop, FREQUENCY);
        lt.start_thread();
        rt.start_thread();

        std::cout << "network follower running — cmd_port " << cmd_port << ", state → "
                  << state_host << ":" << state_port << std::endl;

        bool disabled_on_estop = false;
        while (keep_running) {
            if (net.estop.load() && !disabled_on_estop) {
                std::cout << "[ESTOP] disabling all motors" << std::endl;
                left_arm->disable_all();
                right_arm->disable_all();
                disabled_on_estop = true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }

        lt.stop_thread();
        rt.stop_thread();
        if (rx_thread.joinable()) rx_thread.join();
        if (apply_thread.joinable()) apply_thread.join();
        if (tx_thread.joinable()) tx_thread.join();
        close(rx_fd);
        close(tx_fd);
        left_arm->disable_all();
        right_arm->disable_all();
        std::cout << "network follower stopped." << std::endl;
    } catch (const std::exception &e) {
        std::cerr << "fatal: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
