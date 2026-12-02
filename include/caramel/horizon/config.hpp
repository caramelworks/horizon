#pragma once
// caramel/horizon/config.hpp
// Default Horizon configuration — published to user's config/horizon.hpp on install.

#include <string>
#include <unordered_map>
#include <vector>

namespace caramel::horizon {

// Balancing strategy for distributing workers across queues.
enum class BalanceStrategy {
    Auto,    // Automatically balance based on queue depth
    Simple,  // Round-robin assignment
    False    // No balancing; use static worker counts
};

// Per-environment supervisor configuration.
struct SupervisorConfig {
    std::string connection    = "default";
    std::string queue         = "default";
    BalanceStrategy balance   = BalanceStrategy::Auto;
    int workers               = 1;    // initial worker count
    int min_processes         = 1;    // auto_scaler lower bound
    int max_processes         = 10;   // auto_scaler upper bound
    int tries                 = 3;    // max job attempts
    int timeout               = 60;   // seconds per job
    int sleep                 = 3;    // seconds to sleep when queue empty
    int nice                  = 0;    // process priority (0 = normal)
    bool auto_scaling_enabled = true;
};

// Top-level Horizon configuration.
struct Config {
    std::string environment    = "production";
    bool dark_mode             = false;
    int trim_recent_jobs       = 60;   // minutes
    int trim_failed_jobs       = 10080; // minutes (7 days)
    int recent_job_buffer      = 20;   // seconds
    int fast_termination       = 0;    // 0 = graceful
    std::string memory_limit   = "64";  // MB per worker

    // Named supervisor environments (key = supervisor name)
    std::unordered_map<std::string, SupervisorConfig> environments = {
        {"production", SupervisorConfig{
            .connection = "default",
            .queue = "default",
            .balance = BalanceStrategy::Auto,
            .workers = 2,
            .min_processes = 1,
            .max_processes = 10,
            .tries = 3,
            .timeout = 60,
            .sleep = 3,
        }},
        {"local", SupervisorConfig{
            .connection = "default",
            .queue = "default",
            .balance = BalanceStrategy::Simple,
            .workers = 1,
            .min_processes = 1,
            .max_processes = 3,
            .tries = 1,
            .timeout = 30,
            .sleep = 1,
        }},
    };
};

// Default config factory.
inline Config default_config() {
    return Config{};
}

} // namespace caramel::horizon
