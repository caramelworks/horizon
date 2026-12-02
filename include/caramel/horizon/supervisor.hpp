#pragma once
// caramel/horizon/supervisor.hpp
// Worker pool supervisor — manages a pool of worker threads per queue.
// C++ equivalent of Laravel Horizon's Supervisor: each "worker" is a thread
// pulling jobs from a named queue via a user-supplied fetch/process callback.

#include "config.hpp"
#include "metrics.hpp"

#include <atomic>
#include <chrono>
#include <functional>
#include <list>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace caramel::horizon {

// Status of a single worker.
enum class WorkerStatus { Idle, Running, Paused, Stopped };

// Information about a worker thread managed by the Supervisor.
struct WorkerInfo {
    int            id;
    std::string    queue;
    WorkerStatus   status    = WorkerStatus::Idle;
    int64_t        processed = 0;
    int64_t        failed    = 0;
};

// Callback type: returns true if a job was processed, false if queue was empty.
using WorkerCallback = std::function<bool(const std::string& queue)>;

// Supervisor — manages named worker pools.
class Supervisor {
public:
    explicit Supervisor(SupervisorConfig cfg = {}, MetricsStore* metrics = nullptr)
        : cfg_(std::move(cfg))
        , metrics_(metrics ? metrics : &MetricsStore::instance())
    {}

    ~Supervisor() { stop(); }

    // Set the callback that workers use to fetch and process one job.
    // The callback receives the queue name. Return true if a job was processed.
    Supervisor& on_work(WorkerCallback cb) {
        callback_ = std::move(cb);
        return *this;
    }

    // Start `count` workers for the given queue (defaults to cfg_.queue).
    void start(int count = -1, const std::string& queue = "") {
        std::lock_guard lk(mu_);
        const std::string q = queue.empty() ? cfg_.queue : queue;
        int n = (count < 0) ? cfg_.workers : count;
        for (int i = 0; i < n; ++i)
            spawn_worker(q);
        running_ = true;
    }

    // Stop all workers gracefully.
    void stop() {
        {
            std::lock_guard lk(mu_);
            if (!running_) return;
            running_   = false;
            shutdown_  = true;
        }
        for (auto& [id, t] : threads_)
            if (t.joinable()) t.join();
        threads_.clear();
    }

    // Pause all workers (they finish current job then wait).
    void pause() {
        std::lock_guard lk(mu_);
        paused_ = true;
        for (auto& w : workers_) w.status = WorkerStatus::Paused;
    }

    // Resume paused workers.
    void resume() {
        std::lock_guard lk(mu_);
        paused_ = false;
        for (auto& w : workers_)
            if (w.status == WorkerStatus::Paused) w.status = WorkerStatus::Running;
    }

    // Scale workers for a queue to `count`.
    void scale(int count, const std::string& queue = "") {
        std::lock_guard lk(mu_);
        const std::string q = queue.empty() ? cfg_.queue : queue;
        int current = workers_on_queue(q);
        if (count > current) {
            for (int i = 0; i < count - current; ++i)
                spawn_worker(q);
        } else if (count < current) {
            int to_remove = current - count;
            for (auto& w : workers_) {
                if (w.queue == q && w.status != WorkerStatus::Stopped && to_remove > 0) {
                    w.status = WorkerStatus::Stopped;
                    --to_remove;
                }
            }
        }
    }

    // Current worker count (all queues).
    int worker_count() const {
        std::lock_guard lk(mu_);
        return static_cast<int>(
            std::count_if(workers_.begin(), workers_.end(),
                [](const WorkerInfo& w) { return w.status != WorkerStatus::Stopped; }));
    }

    // Worker info snapshot (copy).
    std::vector<WorkerInfo> worker_infos() const {
        std::lock_guard lk(mu_);
        return {workers_.begin(), workers_.end()};
    }

    // Config accessor.
    const SupervisorConfig& config() const { return cfg_; }

private:
    SupervisorConfig     cfg_;
    MetricsStore*        metrics_;
    WorkerCallback       callback_;
    mutable std::mutex   mu_;
    std::atomic<bool>    running_  = false;
    std::atomic<bool>    paused_   = false;
    std::atomic<bool>    shutdown_ = false;
    std::list<WorkerInfo>                workers_; // list: stable addresses after push_back
    std::unordered_map<int, std::thread> threads_;
    int next_id_ = 0;

    void spawn_worker(const std::string& queue) {
        int id = next_id_++;
        workers_.push_back({id, queue, WorkerStatus::Idle, 0, 0});
        WorkerInfo* info = &workers_.back();

        threads_.emplace(id, std::thread([this, info]() {
            info->status = WorkerStatus::Running;
            while (!shutdown_.load(std::memory_order_relaxed)) {
                if (info->status == WorkerStatus::Stopped) break;

                if (paused_.load(std::memory_order_relaxed)) {
                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(100));
                    continue;
                }

                bool did_work = false;
                if (callback_) {
                    try {
                        did_work = callback_(info->queue);
                        if (did_work) {
                            ++info->processed;
                            metrics_->record_processed(info->queue, 0);
                        }
                    } catch (...) {
                        ++info->failed;
                        metrics_->record_failed(info->queue);
                    }
                }

                if (!did_work) {
                    std::this_thread::sleep_for(
                        std::chrono::seconds(cfg_.sleep > 0 ? cfg_.sleep : 1));
                }
            }
            info->status = WorkerStatus::Stopped;
        }));
    }

    int workers_on_queue(const std::string& queue) const {
        return static_cast<int>(
            std::count_if(workers_.begin(), workers_.end(),
                [&](const WorkerInfo& w) {
                    return w.queue == queue && w.status != WorkerStatus::Stopped;
                }));
    }
};

} // namespace caramel::horizon
