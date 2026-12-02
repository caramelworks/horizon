#pragma once
// caramel/horizon/metrics.hpp
// Job throughput, wait times, and failure metrics per queue.
// Thread-safe in-memory store (suitable for single-process monitoring).

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace caramel::horizon {

using Clock     = std::chrono::steady_clock;
using TimePoint = Clock::time_point;
using Seconds   = std::chrono::seconds;

// Snapshot of metrics for a single queue or job class.
struct MetricSnapshot {
    std::string name;
    int64_t     processed      = 0;  // total jobs completed
    int64_t     failed         = 0;  // total jobs failed
    double      throughput     = 0.0; // jobs/minute (rolling 1-min window)
    double      avg_wait_ms    = 0.0; // average wait time in ms
    double      avg_runtime_ms = 0.0; // average execution time in ms
    int64_t     pending        = 0;  // current pending job estimate
};

// Internal per-queue accumulator.
struct QueueStats {
    std::atomic<int64_t> processed{0};
    std::atomic<int64_t> failed{0};
    std::atomic<int64_t> pending{0};

    // Rolling window for throughput (counts in the last 60s)
    struct TimestampedCount {
        TimePoint at;
        int64_t   count;
    };

    mutable std::mutex mu;
    std::vector<TimestampedCount> recent_completions; // per-completion timestamps
    int64_t total_wait_ms{0};
    int64_t total_runtime_ms{0};
    int64_t runtime_samples{0};
    int64_t wait_samples{0};
};

// MetricsStore — global singleton-friendly, thread-safe metrics collector.
class MetricsStore {
public:
    // Record a job being enqueued on a queue.
    void record_pushed(const std::string& queue) {
        auto& s = get_or_create(queue);
        s.pending.fetch_add(1, std::memory_order_relaxed);
    }

    // Record a job starting execution.
    void record_started(const std::string& queue, int64_t wait_ms) {
        auto& s = get_or_create(queue);
        s.pending.fetch_sub(1, std::memory_order_relaxed);
        {
            std::lock_guard lk(s.mu);
            s.total_wait_ms += wait_ms;
            ++s.wait_samples;
        }
    }

    // Record a successful job completion.
    void record_processed(const std::string& queue, int64_t runtime_ms) {
        auto& s = get_or_create(queue);
        s.processed.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard lk(s.mu);
            s.total_runtime_ms += runtime_ms;
            ++s.runtime_samples;
            s.recent_completions.push_back({Clock::now(), 1});
            prune_old_completions(s);
        }
    }

    // Record a failed job.
    void record_failed(const std::string& queue) {
        get_or_create(queue).failed.fetch_add(1, std::memory_order_relaxed);
    }

    // Snapshot current metrics for a queue.
    MetricSnapshot snapshot(const std::string& queue) const {
        std::lock_guard lk(global_mu_);
        auto it = queues_.find(queue);
        if (it == queues_.end()) return MetricSnapshot{.name = queue};
        return build_snapshot(queue, *it->second);
    }

    // Snapshot all tracked queues.
    std::vector<MetricSnapshot> all_snapshots() const {
        std::lock_guard lk(global_mu_);
        std::vector<MetricSnapshot> out;
        out.reserve(queues_.size());
        for (auto& [name, stats] : queues_)
            out.push_back(build_snapshot(name, *stats));
        return out;
    }

    // Reset all metrics (useful for tests).
    void reset() {
        std::lock_guard lk(global_mu_);
        queues_.clear();
    }

    // Reset metrics for a single queue.
    void reset(const std::string& queue) {
        std::lock_guard lk(global_mu_);
        queues_.erase(queue);
    }

    // Global instance.
    static MetricsStore& instance() {
        static MetricsStore store;
        return store;
    }

private:
    mutable std::mutex global_mu_;
    std::unordered_map<std::string, std::unique_ptr<QueueStats>> queues_;

    QueueStats& get_or_create(const std::string& queue) {
        std::lock_guard lk(global_mu_);
        auto it = queues_.find(queue);
        if (it != queues_.end()) return *it->second;
        auto [ins, _] = queues_.emplace(queue, std::make_unique<QueueStats>());
        return *ins->second;
    }

    static void prune_old_completions(QueueStats& s) {
        // Keep only entries in the last 60 seconds
        auto cutoff = Clock::now() - std::chrono::seconds(60);
        auto& v = s.recent_completions;
        v.erase(
            std::remove_if(v.begin(), v.end(),
                [&](const QueueStats::TimestampedCount& tc) { return tc.at < cutoff; }),
            v.end());
    }

    static MetricSnapshot build_snapshot(const std::string& name, const QueueStats& s) {
        MetricSnapshot snap;
        snap.name       = name;
        snap.processed  = s.processed.load(std::memory_order_relaxed);
        snap.failed     = s.failed.load(std::memory_order_relaxed);
        snap.pending    = s.pending.load(std::memory_order_relaxed);

        // Throughput: completions in last 60s → jobs/minute
        {
            std::lock_guard lk(s.mu);
            auto cutoff = Clock::now() - std::chrono::seconds(60);
            int64_t recent = 0;
            for (auto& tc : s.recent_completions)
                if (tc.at >= cutoff) recent += tc.count;
            snap.throughput = static_cast<double>(recent); // per 60s window = per minute

            if (s.wait_samples > 0)
                snap.avg_wait_ms = static_cast<double>(s.total_wait_ms) / s.wait_samples;
            if (s.runtime_samples > 0)
                snap.avg_runtime_ms = static_cast<double>(s.total_runtime_ms) / s.runtime_samples;
        }
        return snap;
    }
};

// RAII helper to record job execution timing.
class JobTimer {
public:
    JobTimer(MetricsStore& store, std::string queue, int64_t enqueued_at_ms)
        : store_(store), queue_(std::move(queue))
    {
        int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now().time_since_epoch()).count();
        int64_t wait = now_ms - enqueued_at_ms;
        if (wait < 0) wait = 0;
        store_.record_started(queue_, wait);
        start_ = Clock::now();
    }

    ~JobTimer() {
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now() - start_).count();
        if (failed_) store_.record_failed(queue_);
        else store_.record_processed(queue_, elapsed);
    }

    void mark_failed() { failed_ = true; }

private:
    MetricsStore& store_;
    std::string   queue_;
    TimePoint     start_;
    bool          failed_ = false;
};

} // namespace caramel::horizon
