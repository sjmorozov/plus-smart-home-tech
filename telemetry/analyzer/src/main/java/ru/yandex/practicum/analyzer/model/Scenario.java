package ru.yandex.practicum.analyzer.model;


import jakarta.persistence.*;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "scenarios")
@Getter
@NoArgsConstructor
public class Scenario {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String hubId;
    private String name;

    @ElementCollection
    @CollectionTable(name = "scenario_conditions", joinColumns = @JoinColumn(name = "scenario_id"))
    private List<ScenarioCondition> conditions = new ArrayList<>();

    @ElementCollection
    @CollectionTable(name = "scenario_actions", joinColumns = @JoinColumn(name = "scenario_id"))
    private List<ScenarioAction> actions = new ArrayList<>();

    public Scenario(String hubId, String name) {
        this.hubId = hubId;
        this.name = name;
    }
}
