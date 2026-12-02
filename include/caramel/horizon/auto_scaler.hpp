#pragma once
// caramel/horizon/auto_scaler.hpp
// Dynamic worker scaling based on queue depth and throughput metrics.
// Implements Laravel Horizon's auto-balancing strategies.

#include "config.hpp"
#include "metrics.hpp"
#include "supervisor.hpp"

#include <algorithm>
#include <chrono>
#include <functional>
#include <string>
#include <unordered_map>

namespace caramel::horizon {

// ScalingDecision returned by the AutoScaler for a given queue.
struct ScalingDecision {
    std::string queue;
    int         current_workers;
    int         target_workers;
    std::string reason;

    bool needs_scale_up()   const { return target_workers > current_workers; }
    bool needs_scale_down() const { return target_workers < current_workers; }
    bool no_change()        const { return target_workers == current_workers; }
};

// Options for AutoScaler — declared outside the class to avoid nested-aggregate issues.
struct AutoScalerOptions {
    int   min_processes              = 1;
    int   max_processes              = 10;
    int   scale_up_threshold         = 5;    // pending jobs before adding a worker
    int   scale_down_cooldown        = 10;   // seconds idle before removing a worker
    double max_throughput_per_worker = 50.0; // jobs/min that one worker handles
};

// AutoScaler — inspects queue metrics and advises the Supervisor on scaling.
class AutoScaler {
public:
    using Options = AutoScalerOptions;

    explicit AutoScaler(Options opts = Options{}, MetricsStore* metrics = nullptr)
        : opts_(std::move(opts))
        , metrics_(metrics ? metrics : &MetricsStore::instance())
    {}

    // Compute a scaling decision for a single queue given current worker count.
    ScalingDecision decide(const std::string& queue, int current_workers) const {
        MetricSnapshot snap = metrics_->snapshot(queue);

        ScalingDecision d;
        d.queue           = queue;
        d.current_workers = current_workers;
        d.target_workers  = current_workers; // default: no change

        int64_t pending = snap.pending;

        // Scale up: too many pending jobs per worker
        if (pending > static_cast<int64_t>(opts_.scale_up_threshold) * current_workers) {
            int needed = static_cast<int>(
                (pending + opts_.scale_up_threshold - 1) / opts_.scale_up_threshold);
            d.target_workers = std::min(needed, opts_.max_processes);
            d.reason = "pending=" + std::to_string(pending) + " exceeds threshold";
            return d;
        }

        // Scale down: queue is empty or very low
        if (pending == 0 && current_workers > opts_.min_processes) {
            d.target_workers = opts_.min_processes;
            d.reason = "queue empty, scaling to minimum";
            return d;
        }

        d.reason = "within normal range";
        return d;
    }

    // Apply scaling decisions for all queues tracked in metrics.
    // Calls `scale_fn(queue, target)` for each queue that needs adjustment.
    void balance(const std::unordered_map<std::string, int>& current_counts,
                 std::function<void(const std::string&, int)> scale_fn) const
    {
        for (auto& [queue, workers] : current_counts) {
            auto d = decide(queue, workers);
            if (!d.no_change()) {
                scale_fn(queue, d.target_workers);
            }
        }
    }

    // Apply auto-scaling decisions to a Supervisor directly.
    // Returns the list of decisions made.
    std::vector<ScalingDecision> balance(Supervisor& supervisor) const {
        auto infos = supervisor.worker_infos();

        // Build current counts per queue
        std::unordered_map<std::string, int> counts;
        for (auto& w : infos)
            if (w.status != WorkerStatus::Stopped) ++counts[w.queue];

        std::vector<ScalingDecision> decisions;
        for (auto& [queue, workers] : counts) {
            auto d = decide(queue, workers);
            if (!d.no_change()) {
                supervisor.scale(d.target_workers, queue);
            }
            decisions.push_back(std::move(d));
        }
        return decisions;
    }

    const Options& options() const { return opts_; }

private:
    Options       opts_;
    MetricsStore* metrics_;
};

} // namespace caramel::horizon
