package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.Embeddable;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Embeddable
@Getter
@NoArgsConstructor
@AllArgsConstructor
public class ScenarioAction {
    private String sensorId;

    @ManyToOne
    @JoinColumn(name = "action_id")
    private Action action;
}
