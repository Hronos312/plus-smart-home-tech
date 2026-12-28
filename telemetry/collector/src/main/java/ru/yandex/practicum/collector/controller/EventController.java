package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.service.GrpcService;
import ru.yandex.practicum.collector.service.CollectorService;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

@Slf4j
@GrpcService
@RequiredArgsConstructor
public class EventController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private final CollectorService collectorService;

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> observer) {
        collect(() -> collectorService.collectSensorEvent(request), observer);
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> observer) {
        collect(() -> collectorService.collectHubEvent(request), observer);
    }

    private void collect(Supplier<CompletableFuture<Void>> operation, StreamObserver<Empty> observer) {
        CompletableFuture<Void> publication;
        try {
            publication = operation.get();
        } catch (IllegalArgumentException ex) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
            return;
        } catch (RuntimeException ex) {
            fail(observer, ex);
            return;
        }

        // Ответ клиенту отправляем только после подтверждения записи в Kafka.
        publication.whenComplete((ignored, error) -> {
            if (error != null) {
                fail(observer, error);
                return;
            }
            observer.onNext(Empty.getDefaultInstance());
            observer.onCompleted();
        });
    }

    private void fail(StreamObserver<Empty> observer, Throwable error) {
        log.error("Не удалось обработать событие", error);
        observer.onError(Status.INTERNAL.withDescription("Ошибка обработки события")
                .withCause(error).asRuntimeException());
    }
}
