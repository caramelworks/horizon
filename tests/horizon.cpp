// tests/horizon.cpp
// Horizon package unit tests
// Covers: config, metrics, supervisor, auto_scaler, dashboard

#include <caramel/horizon/horizon.hpp>

#include <cassert>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <atomic>

using namespace caramel::horizon;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
#define ASSERT_EQ(a, b) do { \
    auto _a = (a); auto _b = (b); \
    if (_a != _b) { \
        std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ \
                  << " expected " << _b << " got " << _a << "\n"; \
        return false; \
    } \
} while(0)

#define ASSERT_TRUE(x) do { \
    if (!(x)) { \
        std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ \
                  << " expected true: " #x "\n"; \
        return false; \
    } \
} while(0)

#define ASSERT_FALSE(x) ASSERT_TRUE(!(x))

#define ASSERT_GE(a, b) do { \
    if ((a) < (b)) { \
        std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ \
                  << " expected " << (a) << " >= " << (b) << "\n"; \
        return false; \
    } \
} while(0)

static int passed = 0;
static int failed = 0;

#define RUN(name) do { \
    std::cout << "  " << #name << " ... "; \
    if (name()) { std::cout << "ok\n"; ++passed; } \
    else        { std::cout << "FAILED\n"; ++failed; } \
} while(0)

// ---------------------------------------------------------------------------
// Config tests
// ---------------------------------------------------------------------------
bool test_default_config_created() {
    Config cfg = default_config();
    ASSERT_TRUE(cfg.environment == "production");
    ASSERT_GE(cfg.trim_recent_jobs, 1);
    ASSERT_GE(cfg.trim_failed_jobs, 1);
    ASSERT_TRUE(cfg.environments.count("production") > 0);
    ASSERT_TRUE(cfg.environments.count("local") > 0);
    return true;
}

bool test_supervisor_config_defaults() {
    SupervisorConfig sc{};
    ASSERT_GE(sc.workers, 1);
    ASSERT_GE(sc.min_processes, 1);
    ASSERT_GE(sc.max_processes, sc.min_processes);
    ASSERT_GE(sc.tries, 1);
    ASSERT_GE(sc.timeout, 1);
    return true;
}

bool test_balance_strategy_values() {
    ASSERT_TRUE(BalanceStrategy::Auto   != BalanceStrategy::Simple);
    ASSERT_TRUE(BalanceStrategy::Simple != BalanceStrategy::False);
    ASSERT_TRUE(BalanceStrategy::Auto   != BalanceStrategy::False);
    return true;
}

// ---------------------------------------------------------------------------
// Metrics tests
// ---------------------------------------------------------------------------
bool test_metrics_store_singleton() {
    auto& a = MetricsStore::instance();
    auto& b = MetricsStore::instance();
    ASSERT_TRUE(&a == &b);
    return true;
}

bool test_metrics_record_pushed() {
    MetricsStore store;
    store.record_pushed("emails");
    store.record_pushed("emails");
    auto snap = store.snapshot("emails");
    ASSERT_EQ(snap.name, std::string("emails"));
    ASSERT_EQ(snap.pending, 2);
    return true;
}

bool test_metrics_record_processed() {
    MetricsStore store;
    store.record_pushed("orders");
    store.record_started("orders", 50);
    store.record_processed("orders", 100);
    auto snap = store.snapshot("orders");
    ASSERT_EQ(snap.processed, 1);
    ASSERT_EQ(snap.failed, 0);
    ASSERT_EQ(snap.pending, 0);
    ASSERT_GE(snap.avg_wait_ms, 50.0);
    ASSERT_GE(snap.avg_runtime_ms, 100.0);
    return true;
}

bool test_metrics_record_failed() {
    MetricsStore store;
    store.record_pushed("payments");
    store.record_started("payments", 10);
    store.record_failed("payments");
    auto snap = store.snapshot("payments");
    ASSERT_EQ(snap.failed, 1);
    ASSERT_EQ(snap.processed, 0);
    return true;
}

bool test_metrics_all_snapshots() {
    MetricsStore store;
    store.record_pushed("q1");
    store.record_pushed("q2");
    store.record_pushed("q3");
    auto snaps = store.all_snapshots();
    ASSERT_GE(static_cast<int>(snaps.size()), 3);
    return true;
}

bool test_metrics_reset() {
    MetricsStore store;
    store.record_pushed("temp");
    store.record_pushed("temp");
    store.reset("temp");
    auto snap = store.snapshot("temp");
    ASSERT_EQ(snap.pending, 0);
    return true;
}

bool test_metrics_throughput_nonzero_after_completion() {
    MetricsStore store;
    for (int i = 0; i < 5; ++i) {
        store.record_pushed("fast_q");
        store.record_started("fast_q", 1);
        store.record_processed("fast_q", 10);
    }
    auto snap = store.snapshot("fast_q");
    ASSERT_GE(snap.throughput, 1.0); // at least 1 job/min window
    return true;
}

bool test_job_timer_success() {
    MetricsStore store;
    store.record_pushed("timer_q");
    {
        int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now().time_since_epoch()).count();
        JobTimer t(store, "timer_q", now_ms - 100);
        // timer destructor records processed
    }
    auto snap = store.snapshot("timer_q");
    ASSERT_EQ(snap.processed, 1);
    ASSERT_EQ(snap.failed, 0);
    return true;
}

bool test_job_timer_failure() {
    MetricsStore store;
    store.record_pushed("fail_q");
    {
        int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now().time_since_epoch()).count();
        JobTimer t(store, "fail_q", now_ms);
        t.mark_failed();
    }
    auto snap = store.snapshot("fail_q");
    ASSERT_EQ(snap.failed, 1);
    ASSERT_EQ(snap.processed, 0);
    return true;
}

// ---------------------------------------------------------------------------
// Supervisor tests
// ---------------------------------------------------------------------------
bool test_supervisor_initial_state() {
    SupervisorConfig cfg{};
    cfg.workers = 0; // start with no workers
    Supervisor sup(cfg);
    ASSERT_EQ(sup.worker_count(), 0);
    return true;
}

bool test_supervisor_start_stop() {
    SupervisorConfig cfg{};
    cfg.queue   = "default";
    cfg.workers = 2;
    cfg.sleep   = 1;
    Supervisor sup(cfg);

    std::atomic<int> calls{0};
    sup.on_work([&calls](const std::string&) {
        ++calls;
        return false; // queue empty → sleep
    });

    sup.start(2);
    ASSERT_EQ(sup.worker_count(), 2);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    sup.stop();
    ASSERT_EQ(sup.worker_count(), 0);
    return true;
}

bool test_supervisor_worker_infos() {
    SupervisorConfig cfg{};
    cfg.queue   = "emails";
    cfg.workers = 1;
    cfg.sleep   = 1;
    Supervisor sup(cfg);
    sup.on_work([](const std::string&) { return false; });
    sup.start(1);

    auto infos = sup.worker_infos();
    ASSERT_EQ(static_cast<int>(infos.size()), 1);
    ASSERT_TRUE(infos[0].queue == "emails");
    sup.stop();
    return true;
}

bool test_supervisor_pause_resume() {
    SupervisorConfig cfg{};
    cfg.queue = "default";
    cfg.sleep = 1;
    Supervisor sup(cfg);

    std::atomic<int> work_count{0};
    sup.on_work([&work_count](const std::string&) {
        ++work_count;
        return false;
    });

    sup.start(1);
    sup.pause();
    int count_after_pause = work_count.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    int count_after_sleep = work_count.load();
    // After pause, no new work should be done (count stays same)
    ASSERT_TRUE(count_after_sleep - count_after_pause <= 2); // tolerate 1-2 in-flight
    sup.resume();
    sup.stop();
    return true;
}

bool test_supervisor_config_stored() {
    SupervisorConfig cfg{};
    cfg.queue = "myqueue";
    cfg.workers = 5;
    cfg.timeout = 120;
    Supervisor sup(cfg);
    ASSERT_TRUE(sup.config().queue == "myqueue");
    ASSERT_EQ(sup.config().workers, 5);
    ASSERT_EQ(sup.config().timeout, 120);
    return true;
}

// ---------------------------------------------------------------------------
// AutoScaler tests
// ---------------------------------------------------------------------------
bool test_autoscaler_no_change_when_ok() {
    MetricsStore metrics;
    // No pending jobs → decide to stay at min_processes
    AutoScaler::Options opts{.min_processes = 1, .max_processes = 10, .scale_up_threshold = 5};
    AutoScaler scaler(opts, &metrics);

    auto d = scaler.decide("idle_q", 1);
    // With 0 pending and 1 worker at min, may stay or go to min=1
    ASSERT_EQ(d.target_workers, 1);
    return true;
}

bool test_autoscaler_scale_up_when_pending() {
    MetricsStore metrics;
    for (int i = 0; i < 20; ++i) metrics.record_pushed("busy_q");

    AutoScaler::Options opts{.min_processes = 1, .max_processes = 10, .scale_up_threshold = 3};
    AutoScaler scaler(opts, &metrics);

    auto d = scaler.decide("busy_q", 1);
    ASSERT_TRUE(d.needs_scale_up());
    ASSERT_GE(d.target_workers, 2);
    return true;
}

bool test_autoscaler_scale_down_when_empty() {
    MetricsStore metrics;
    // Start with high workers, queue is empty
    AutoScaler::Options opts{.min_processes = 1, .max_processes = 10, .scale_up_threshold = 5};
    AutoScaler scaler(opts, &metrics);

    auto d = scaler.decide("empty_q", 5);
    ASSERT_TRUE(d.needs_scale_down());
    ASSERT_EQ(d.target_workers, 1);
    return true;
}

bool test_autoscaler_respects_max_processes() {
    MetricsStore metrics;
    for (int i = 0; i < 100; ++i) metrics.record_pushed("flood_q");

    AutoScaler::Options opts{.min_processes = 1, .max_processes = 4, .scale_up_threshold = 2};
    AutoScaler scaler(opts, &metrics);

    auto d = scaler.decide("flood_q", 1);
    ASSERT_TRUE(d.target_workers <= 4);
    return true;
}

bool test_autoscaler_balance_calls_scale_fn() {
    MetricsStore metrics;
    for (int i = 0; i < 15; ++i) metrics.record_pushed("scale_q");

    AutoScaler::Options opts{.min_processes = 1, .max_processes = 8, .scale_up_threshold = 3};
    AutoScaler scaler(opts, &metrics);

    std::unordered_map<std::string, int> current = {{"scale_q", 1}};
    std::string scaled_queue;
    int scaled_to = -1;

    scaler.balance(current, [&](const std::string& q, int n) {
        scaled_queue = q;
        scaled_to    = n;
    });

    ASSERT_TRUE(scaled_queue == "scale_q");
    ASSERT_GE(scaled_to, 2);
    return true;
}

bool test_autoscaler_scaling_decision_flags() {
    ScalingDecision d;
    d.current_workers = 3;
    d.target_workers  = 5;
    ASSERT_TRUE(d.needs_scale_up());
    ASSERT_FALSE(d.needs_scale_down());
    ASSERT_FALSE(d.no_change());

    d.target_workers = 1;
    ASSERT_FALSE(d.needs_scale_up());
    ASSERT_TRUE(d.needs_scale_down());

    d.target_workers = 3;
    ASSERT_TRUE(d.no_change());
    return true;
}

// ---------------------------------------------------------------------------
// Dashboard tests
// ---------------------------------------------------------------------------
bool test_dashboard_metrics_handler() {
    MetricsStore metrics;
    metrics.record_pushed("q1");
    metrics.record_started("q1", 10);
    metrics.record_processed("q1", 50);

    DashboardHandler handler(nullptr, &metrics);
    auto fn = handler.metrics_handler();
    auto resp = fn();
    ASSERT_EQ(resp.status, 200);
    ASSERT_TRUE(resp.body.find("q1") != std::string::npos);
    ASSERT_TRUE(resp.content_type == "application/json");
    return true;
}

bool test_dashboard_queue_metrics_handler() {
    MetricsStore metrics;
    metrics.record_pushed("invoices");
    metrics.record_started("invoices", 5);
    metrics.record_processed("invoices", 30);

    DashboardHandler handler(nullptr, &metrics);
    auto fn = handler.queue_metrics_handler();
    auto resp = fn("invoices");
    ASSERT_EQ(resp.status, 200);
    ASSERT_TRUE(resp.body.find("invoices") != std::string::npos);
    ASSERT_TRUE(resp.body.find("\"processed\":1") != std::string::npos);
    return true;
}

bool test_dashboard_workers_no_supervisor() {
    MetricsStore metrics;
    DashboardHandler handler(nullptr, &metrics);
    auto fn = handler.workers_handler();
    auto resp = fn();
    ASSERT_EQ(resp.status, 503);
    ASSERT_TRUE(resp.body.find("error") != std::string::npos);
    return true;
}

bool test_dashboard_workers_with_supervisor() {
    MetricsStore metrics;
    SupervisorConfig cfg{};
    cfg.queue = "default";
    cfg.sleep = 1;
    Supervisor sup(cfg);
    sup.on_work([](const std::string&) { return false; });
    sup.start(2);

    DashboardHandler handler(&sup, &metrics);
    auto fn = handler.workers_handler();
    auto resp = fn();
    ASSERT_EQ(resp.status, 200);
    ASSERT_TRUE(resp.body.find("\"queue\"") != std::string::npos);
    sup.stop();
    return true;
}

bool test_dashboard_stats_handler() {
    MetricsStore metrics;
    metrics.record_pushed("stats_q");
    metrics.record_started("stats_q", 5);
    metrics.record_processed("stats_q", 20);
    metrics.record_failed("stats_q");

    DashboardHandler handler(nullptr, &metrics);
    auto fn = handler.stats_handler();
    auto resp = fn();
    ASSERT_EQ(resp.status, 200);
    ASSERT_TRUE(resp.body.find("total_processed") != std::string::npos);
    ASSERT_TRUE(resp.body.find("total_failed") != std::string::npos);
    ASSERT_TRUE(resp.body.find("total_pending") != std::string::npos);
    return true;
}

bool test_dashboard_pause_resume_handlers() {
    MetricsStore metrics;
    SupervisorConfig cfg{};
    cfg.queue = "default";
    cfg.sleep = 1;
    Supervisor sup(cfg);
    sup.on_work([](const std::string&) { return false; });
    sup.start(1);

    DashboardHandler handler(&sup, &metrics);

    auto pause_fn  = handler.pause_handler();
    auto resume_fn = handler.resume_handler();

    auto pause_resp = pause_fn();
    ASSERT_EQ(pause_resp.status, 200);
    ASSERT_TRUE(pause_resp.body.find("paused") != std::string::npos);

    auto resume_resp = resume_fn();
    ASSERT_EQ(resume_resp.status, 200);
    ASSERT_TRUE(resume_resp.body.find("running") != std::string::npos);

    sup.stop();
    return true;
}

bool test_dashboard_json_escaping() {
    MetricsStore metrics;
    // Queue name with special chars — ensure it doesn't crash
    metrics.record_pushed("test-queue_1");
    DashboardHandler handler(nullptr, &metrics);
    auto fn  = handler.metrics_handler();
    auto resp = fn();
    ASSERT_EQ(resp.status, 200);
    ASSERT_TRUE(!resp.body.empty());
    return true;
}

bool test_horizon_prefix_constant() {
    ASSERT_TRUE(std::string(kHorizonPrefix) == "/horizon");
    return true;
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------
int main() {
    std::cout << "\nCaramel Horizon — unit tests\n";
    std::cout << "============================\n\n";

    std::cout << "[config]\n";
    RUN(test_default_config_created);
    RUN(test_supervisor_config_defaults);
    RUN(test_balance_strategy_values);

    std::cout << "\n[metrics]\n";
    RUN(test_metrics_store_singleton);
    RUN(test_metrics_record_pushed);
    RUN(test_metrics_record_processed);
    RUN(test_metrics_record_failed);
    RUN(test_metrics_all_snapshots);
    RUN(test_metrics_reset);
    RUN(test_metrics_throughput_nonzero_after_completion);
    RUN(test_job_timer_success);
    RUN(test_job_timer_failure);

    std::cout << "\n[supervisor]\n";
    RUN(test_supervisor_initial_state);
    RUN(test_supervisor_start_stop);
    RUN(test_supervisor_worker_infos);
    RUN(test_supervisor_pause_resume);
    RUN(test_supervisor_config_stored);

    std::cout << "\n[auto_scaler]\n";
    RUN(test_autoscaler_no_change_when_ok);
    RUN(test_autoscaler_scale_up_when_pending);
    RUN(test_autoscaler_scale_down_when_empty);
    RUN(test_autoscaler_respects_max_processes);
    RUN(test_autoscaler_balance_calls_scale_fn);
    RUN(test_autoscaler_scaling_decision_flags);

    std::cout << "\n[dashboard]\n";
    RUN(test_dashboard_metrics_handler);
    RUN(test_dashboard_queue_metrics_handler);
    RUN(test_dashboard_workers_no_supervisor);
    RUN(test_dashboard_workers_with_supervisor);
    RUN(test_dashboard_stats_handler);
    RUN(test_dashboard_pause_resume_handlers);
    RUN(test_dashboard_json_escaping);
    RUN(test_horizon_prefix_constant);

    std::cout << "\n---\n";
    std::cout << "Passed: " << passed << "  Failed: " << failed << "\n";
    return failed == 0 ? 0 : 1;
}
