#pragma once
// caramel/horizon/dashboard.hpp
// HTTP route handlers for the Horizon queue monitoring dashboard.
// Provides a JSON API for queue metrics; can be mounted into the app router.

#include "config.hpp"
#include "metrics.hpp"
#include "supervisor.hpp"

#include <functional>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace caramel::horizon {

// Simple JSON builder (avoids external deps in the package itself).
namespace detail {

inline std::string json_string(const std::string& s) {
    std::string out = "\"";
    for (char c : s) {
        if (c == '"')       out += "\\\"";
        else if (c == '\\') out += "\\\\";
        else if (c == '\n') out += "\\n";
        else                out += c;
    }
    out += '"';
    return out;
}

inline std::string snapshot_to_json(const MetricSnapshot& s) {
    std::ostringstream o;
    o << "{"
      << "\"name\":"          << json_string(s.name) << ","
      << "\"processed\":"     << s.processed          << ","
      << "\"failed\":"        << s.failed             << ","
      << "\"throughput\":"    << s.throughput         << ","
      << "\"avg_wait_ms\":"   << s.avg_wait_ms        << ","
      << "\"avg_runtime_ms\":" << s.avg_runtime_ms    << ","
      << "\"pending\":"       << s.pending
      << "}";
    return o.str();
}

inline std::string worker_to_json(const WorkerInfo& w) {
    std::string status;
    switch (w.status) {
        case WorkerStatus::Idle:    status = "idle";    break;
        case WorkerStatus::Running: status = "running"; break;
        case WorkerStatus::Paused:  status = "paused";  break;
        case WorkerStatus::Stopped: status = "stopped"; break;
    }
    std::ostringstream o;
    o << "{"
      << "\"id\":"        << w.id                    << ","
      << "\"queue\":"     << json_string(w.queue)    << ","
      << "\"status\":"    << json_string(status)     << ","
      << "\"processed\":" << w.processed             << ","
      << "\"failed\":"    << w.failed
      << "}";
    return o.str();
}

} // namespace detail

// DashboardResponse — simple HTTP-like response from dashboard handlers.
struct DashboardResponse {
    int         status      = 200;
    std::string content_type = "application/json";
    std::string body;
};

// DashboardHandler — provides route handler functions for Horizon's JSON API.
//
// Usage (wire into your Caramel router):
//   auto h = DashboardHandler(supervisor, metrics);
//   router.get("/horizon/api/metrics", h.metrics_handler());
//   router.get("/horizon/api/workers", h.workers_handler());
//
// All handlers return a DashboardResponse with a JSON body.
class DashboardHandler {
public:
    explicit DashboardHandler(Supervisor* supervisor = nullptr,
                              MetricsStore* metrics  = nullptr)
        : supervisor_(supervisor)
        , metrics_(metrics ? metrics : &MetricsStore::instance())
    {}

    // GET /horizon/api/metrics — returns metrics for all queues.
    std::function<DashboardResponse()> metrics_handler() {
        return [this]() -> DashboardResponse {
            auto snapshots = metrics_->all_snapshots();
            std::ostringstream body;
            body << "[";
            for (size_t i = 0; i < snapshots.size(); ++i) {
                if (i > 0) body << ",";
                body << detail::snapshot_to_json(snapshots[i]);
            }
            body << "]";
            return {200, "application/json", body.str()};
        };
    }

    // GET /horizon/api/metrics/{queue} — metrics for a single queue.
    std::function<DashboardResponse(const std::string&)> queue_metrics_handler() {
        return [this](const std::string& queue) -> DashboardResponse {
            auto snap = metrics_->snapshot(queue);
            return {200, "application/json", detail::snapshot_to_json(snap)};
        };
    }

    // GET /horizon/api/workers — returns worker info.
    std::function<DashboardResponse()> workers_handler() {
        return [this]() -> DashboardResponse {
            if (!supervisor_) {
                return {503, "application/json",
                        "{\"error\":\"no supervisor configured\"}"};
            }
            auto workers = supervisor_->worker_infos();
            std::ostringstream body;
            body << "[";
            for (size_t i = 0; i < workers.size(); ++i) {
                if (i > 0) body << ",";
                body << detail::worker_to_json(workers[i]);
            }
            body << "]";
            return {200, "application/json", body.str()};
        };
    }

    // GET /horizon/api/stats — aggregate summary.
    std::function<DashboardResponse()> stats_handler() {
        return [this]() -> DashboardResponse {
            auto snapshots = metrics_->all_snapshots();
            int64_t total_processed = 0, total_failed = 0, total_pending = 0;
            double  total_throughput = 0.0;
            for (auto& s : snapshots) {
                total_processed  += s.processed;
                total_failed     += s.failed;
                total_pending    += s.pending;
                total_throughput += s.throughput;
            }

            int workers = supervisor_ ? supervisor_->worker_count() : 0;

            std::ostringstream body;
            body << "{"
                 << "\"total_processed\":"  << total_processed  << ","
                 << "\"total_failed\":"     << total_failed     << ","
                 << "\"total_pending\":"    << total_pending    << ","
                 << "\"total_throughput\":" << total_throughput << ","
                 << "\"workers\":"          << workers          << ","
                 << "\"queues\":"           << snapshots.size()
                 << "}";
            return {200, "application/json", body.str()};
        };
    }

    // POST /horizon/api/pause — pause all workers.
    std::function<DashboardResponse()> pause_handler() {
        return [this]() -> DashboardResponse {
            if (supervisor_) supervisor_->pause();
            return {200, "application/json", "{\"status\":\"paused\"}"};
        };
    }

    // POST /horizon/api/resume — resume paused workers.
    std::function<DashboardResponse()> resume_handler() {
        return [this]() -> DashboardResponse {
            if (supervisor_) supervisor_->resume();
            return {200, "application/json", "{\"status\":\"running\"}"};
        };
    }

private:
    Supervisor*   supervisor_;
    MetricsStore* metrics_;
};

// Route prefix for all Horizon dashboard routes.
inline constexpr const char* kHorizonPrefix = "/horizon";

} // namespace caramel::horizon
