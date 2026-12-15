package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.service.CollectorService;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class EventController {

    private final CollectorService collectorService;

    @PostMapping(value = "/sensors", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<Void>> collectSensorEvent(@Valid @RequestBody SensorEvent event) {
        return buildResponse(collectorService.collectSensorEvent(event));
    }

    @PostMapping(value = "/hubs", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<Void>> collectHubEvent(@Valid @RequestBody HubEvent event) {
        return buildResponse(collectorService.collectHubEvent(event));
    }

    private CompletableFuture<ResponseEntity<Void>> buildResponse(CompletableFuture<Void> future) {
        return future.handle((result, exception) ->
                exception == null ? ResponseEntity.ok().build() : ResponseEntity.internalServerError().build()
        );
    }
}