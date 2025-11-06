package com.example.exchange;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List; 
import java.util.Optional;
import java.util.Set; 
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping
public class SequenceController {

  private final AtomicLong nextSequenceNumber = new AtomicLong(1);
  private final ConcurrentMap<Long, SequenceMessage> idToMessage = new ConcurrentHashMap<>();
  private final ConcurrentLinkedDeque<Long> order = new ConcurrentLinkedDeque<>();
  private final Set<String> usedValues = ConcurrentHashMap.newKeySet();
  private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

  private final int maxEntries;

  public SequenceController(@Value("${sequence.store.maxEntries:10000}") int maxEntries) {
    this.maxEntries = Math.max(100, maxEntries);
  }

  // --- REST: Query by id ---
  @GetMapping("/api/sequences/{id}")
  public ResponseEntity<SequenceMessage> getById(@PathVariable("id") long id) {
    return getMessageById(id).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
  }

  // --- REST: Latest N ---
  @GetMapping("/api/sequences/latest")
  public List<SequenceMessage> latest(@RequestParam(name = "limit", defaultValue = "50") int limit) {
    if (limit <= 0) {
      return Collections.emptyList();
    }
    List<SequenceMessage> result = new ArrayList<>(Math.min(limit, idToMessage.size()));
    var it = order.descendingIterator();
    int count = 0;
    while (it.hasNext() && count < limit) {
      Long id = it.next();
      SequenceMessage msg = idToMessage.get(id);
      if (msg != null) {
        result.add(msg);
        count++;
      }
    }
    return result;
  }

  // --- SSE stream ---
  @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  public SseEmitter stream() {
    SseEmitter emitter = new SseEmitter(0L); // no server-side timeout
    emitters.add(emitter);

    emitter.onCompletion(() -> emitters.remove(emitter));
    emitter.onTimeout(() -> emitters.remove(emitter));
    emitter.onError(e -> emitters.remove(emitter));

    try {
      emitter.send(SseEmitter.event().name("ready").data("ok"));
    } catch (IOException ignored) {
      emitters.remove(emitter);
    }
    return emitter;
  }

  // --- Generator: runs at a fixed rate and broadcasts to all SSE clients ---
  @Scheduled(fixedRateString = "${sequence.publish.fixedRateMs:250}")
  public void publish() {
    SequenceMessage message = generateNext();
    List<SseEmitter> toRemove = new ArrayList<>();
    for (SseEmitter emitter : emitters) {
      try {
        emitter.send(SseEmitter.event().name("sequence").data(message));
      } catch (IOException e) {
        toRemove.add(emitter);
      }
    }
    if (!toRemove.isEmpty()) {
      emitters.removeAll(toRemove);
    }
  }

  // --- Internal state & helpers ---
  private Optional<SequenceMessage> getMessageById(long id) {
    return Optional.ofNullable(idToMessage.get(id));
  }

  private SequenceMessage generateNext() {
    long id = nextSequenceNumber.getAndIncrement();
    String uniqueValue = generateUniqueRandomString();
    
    SequenceMessage message = new SequenceMessage(id, uniqueValue, Instant.now());
    put(message);
    return message;
  }

  private void put(SequenceMessage message) {
    idToMessage.put(message.sequenceNumber(), message);
    order.addLast(message.sequenceNumber());
    trimIfNeeded();
  }

  private void trimIfNeeded() {
    while (order.size() > maxEntries) {
      Long oldestId = order.pollFirst();
      if (oldestId == null) {
        break;
      }
      SequenceMessage removed = idToMessage.remove(oldestId);
      if (removed != null) {
        usedValues.remove(removed.value());
      }
    }
  }

  private String generateUniqueRandomString() {
    String candidate;
    do {
      candidate = UUID.randomUUID().toString();
    } while (!usedValues.add(candidate));
    return candidate;
  }

  public record SequenceMessage(long sequenceNumber, String value, Instant timestamp) {}
}


