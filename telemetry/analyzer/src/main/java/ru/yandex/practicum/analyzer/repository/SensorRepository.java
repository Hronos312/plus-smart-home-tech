package ru.yandex.practicum.analyzer.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.yandex.practicum.analyzer.model.Sensor;

import java.util.Set;

public interface SensorRepository extends JpaRepository<Sensor, String> {
    long countByHubIdAndIdIn(String hubId, Set<String> ids);

    boolean existsByIdAndHubId(String id, String hubId);
}
