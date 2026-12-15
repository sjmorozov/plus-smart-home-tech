package ru.yandex.practicum.analyzer.repository;

import ru.yandex.practicum.analyzer.model.Action;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ActionRepository extends JpaRepository<Action, Long> {
}
