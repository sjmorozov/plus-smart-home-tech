package ru.yandex.practicum.analyzer.repository;

import ru.yandex.practicum.analyzer.model.Scenario;

import org.springframework.data.jpa.repository.JpaRepository;

import org.springframework.data.jpa.repository.Query;
import java.util.List;
import java.util.Optional;

public interface ScenarioRepository extends JpaRepository<Scenario, Long> {
    @Query("select s from Scenario s left join fetch s.conditions c left join fetch c.condition where s.hubId = :hubId")
    List<Scenario> findWithConditions(String hubId);

    @Query("select s from Scenario s left join fetch s.actions a left join fetch a.action where s.hubId = :hubId")
    List<Scenario> findWithActions(String hubId);

    @Query("""
            select distinct s from Scenario s
            left join s.conditions c left join s.actions a
            where c.sensorId = :sensorId or a.sensorId = :sensorId
            """)
    List<Scenario> findUsingSensor(String sensorId);

    Optional<Scenario> findByHubIdAndName(String hubId, String name);
}
