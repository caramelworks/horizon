# Caramel Horizon

Queue monitoring dashboard for the Caramel C++ framework — a port of Laravel Horizon.

## Install

```bash
caramel install horizon
```

## Quickstart

```cpp
#include <caramel/horizon/horizon.hpp>

using namespace caramel::horizon;

// 1. Configure
auto cfg = default_config();
cfg.environment = "production";

// 2. Create a supervisor with a worker callback
SupervisorConfig sup_cfg = cfg.environments["production"];
Supervisor supervisor(sup_cfg);

supervisor.on_work([](const std::string& queue) -> bool {
    // Pull and process one job from `queue`
    // Return true if a job was processed, false if queue was empty
    return false;
});

// 3. Start workers
supervisor.start(2); // 2 worker threads

// 4. Monitor metrics
MetricsStore& metrics = MetricsStore::instance();
metrics.record_pushed("emails");
metrics.record_started("emails", /*wait_ms=*/50);
metrics.record_processed("emails", /*runtime_ms=*/120);

auto snap = metrics.snapshot("emails");
// snap.processed, snap.failed, snap.throughput, snap.avg_wait_ms ...

// 5. Auto-scale workers based on queue depth
AutoScaler::Options opts{.min_processes = 1, .max_processes = 10};
AutoScaler scaler(opts);
auto decisions = scaler.balance(supervisor);

// 6. Dashboard JSON API handlers
DashboardHandler dashboard(&supervisor, &metrics);

// Wire into your router:
//   router.get("/horizon/api/metrics", dashboard.metrics_handler());
//   router.get("/horizon/api/workers", dashboard.workers_handler());
//   router.get("/horizon/api/stats",   dashboard.stats_handler());
//   router.post("/horizon/api/pause",  dashboard.pause_handler());
//   router.post("/horizon/api/resume", dashboard.resume_handler());

// 7. Stop supervisor
supervisor.stop();
```

## Components

| Component    | Description |
|-------------|-------------|
| `config`    | Environments, balancing strategies, supervisor settings |
| `metrics`   | Thread-safe job throughput, wait times, failure counters |
| `supervisor`| Worker thread pool management (start/stop/scale/pause) |
| `auto_scaler`| Dynamic scaling based on queue depth and throughput |
| `dashboard` | JSON API handlers for the monitoring UI |

## Configuration

After install, edit `config/horizon.hpp` to customize:

```cpp
#include <caramel/horizon/config.hpp>

inline caramel::horizon::Config configure_horizon() {
    caramel::horizon::Config cfg;
    cfg.environment = "production";
    cfg.trim_recent_jobs = 60;    // minutes
    cfg.trim_failed_jobs = 10080; // 7 days

    cfg.environments["production"] = {
        .connection = "default",
        .queue      = "default",
        .balance    = caramel::horizon::BalanceStrategy::Auto,
        .workers    = 4,
        .min_processes = 2,
        .max_processes = 20,
    };
    return cfg;
}
```
