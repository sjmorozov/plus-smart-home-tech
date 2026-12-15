package ru.yandex.practicum.analyzer.repository;

import ru.yandex.practicum.analyzer.model.Condition;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ConditionRepository extends JpaRepository<Condition, Long> {
}
