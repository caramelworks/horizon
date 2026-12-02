#pragma once
// caramel/horizon/service_provider.hpp
// Auto-registered service provider for Caramel Horizon.
// Registers the MetricsStore, Supervisor, and DashboardHandler in the container.

#include "config.hpp"
#include "dashboard.hpp"
#include "metrics.hpp"
#include "supervisor.hpp"

#include <caramel/service_provider.hpp>
#include <caramel/container.hpp>

namespace caramel::horizon {

class HorizonServiceProvider : public caramel::ServiceProvider {
public:
    void register_services(caramel::Container& container) override {
        // MetricsStore: expose the global singleton via a non-owning shared_ptr
        container.singleton<MetricsStore>(
            [](caramel::Container&) -> std::shared_ptr<MetricsStore> {
                return std::shared_ptr<MetricsStore>(
                    &MetricsStore::instance(), [](MetricsStore*) {});
            });

        // Supervisor: singleton with default production config
        container.singleton<Supervisor>(
            [](caramel::Container&) -> std::shared_ptr<Supervisor> {
                auto cfg = default_config();
                SupervisorConfig sup_cfg{};
                auto it = cfg.environments.find("production");
                if (it != cfg.environments.end()) sup_cfg = it->second;
                return std::make_shared<Supervisor>(sup_cfg);
            });

        // DashboardHandler: depends on Supervisor + MetricsStore
        container.singleton<DashboardHandler>(
            [](caramel::Container& c) -> std::shared_ptr<DashboardHandler> {
                auto sup     = c.make<Supervisor>();
                auto metrics = c.make<MetricsStore>();
                return std::make_shared<DashboardHandler>(sup.get(), metrics.get());
            });
    }

    bool is_deferred() const override { return true; }

    std::vector<std::string> provides() const override {
        return {
            "caramel::horizon::MetricsStore",
            "caramel::horizon::Supervisor",
            "caramel::horizon::DashboardHandler",
        };
    }
};

} // namespace caramel::horizon
