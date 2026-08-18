/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.variable;

import io.camunda.zeebe.el.ContextValue;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.agrona.DirectBuffer;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * {@link MappingResultBuilder} for input mappings: a mapping to a nested target descends into (or
 * creates) intermediate objects and never merges into the accumulated document; a mapping whose
 * target collides structurally with an earlier one (a value where an object is needed, or vice
 * versa) replaces the earlier entry — last-wins. A <em>read</em> of a name a nested target built is
 * layered over the value that name resolves to in the element's scope chain, so keys no mapping
 * defined fall through instead of disappearing. A context that replaced a value an earlier mapping
 * assigned to the whole name shadows it totally and stops the fall-through for its whole subtree.
 */
@NullMarked
public final class InputMappingResultBuilder extends MappingResultBuilder {

  /**
   * Insertion-ordered deliberately. This order becomes the order the VARIABLE records are written
   * in when the document is merged into the scope, and the key order inside the MsgPack bytes of a
   * stored nested value. Both must come out identical on every replica, so it cannot be left to
   * {@link java.util.HashMap}'s iteration order.
   */
  private final Map<String, Entry> entries = new LinkedHashMap<>();

  /**
   * Resolves a top-level variable name to the value the element's scope chain gives it — the value
   * a nested target partially shadows.
   */
  private final Function<String, @Nullable DirectBuffer> scopeValueResolver;

  /**
   * @param scopeValueResolver resolves a top-level variable name to the value the scope chain gives
   *     it, or {@code null} when there is none
   */
  public InputMappingResultBuilder(
      final Function<String, @Nullable DirectBuffer> scopeValueResolver) {
    this.scopeValueResolver = scopeValueResolver;
  }

  @Override
  public void put(final List<String> targetPath, final ContextValue value) {
    Map<String, Entry> current = entries;
    for (int i = 0; i < targetPath.size() - 1; i++) {
      current = getOrCreateContext(current, targetPath.get(i)).entries();
    }
    current.put(targetPath.getLast(), new Entry.Value(copyIfMsgPack(value)));
  }

  /**
   * Returns the accumulated value of the given top-level variable, or {@code null} if no mapping
   * has produced it yet. A nested structure is materialized on lookup, layered over the value its
   * name resolves to in the scope chain, unless an earlier mapping assigned that name whole.
   */
  @Override
  public @Nullable ContextValue getVariable(final String name) {
    final var entry = entries.get(name);
    if (entry == null) {
      return null;
    } else if (entry instanceof Entry.Value(final var value)) {
      return value;
    } else {
      final var context = (Entry.Context) entry;
      final var shadowed = context.replacedEarlierValue() ? null : scopeValueResolver.apply(name);
      return materialize(context.entries(), shadowed);
    }
  }

  @Override
  protected ContextValue.Structure snapshot() {
    return materialize(entries, null);
  }

  /**
   * Returns the context at the given key, creating a fresh (never seeded) one if the current entry
   * is absent or a plain value. A plain value means an earlier mapping already assigned this whole
   * path, so the fresh context is marked as having replaced it and never falls through to it on
   * read.
   */
  private Entry.Context getOrCreateContext(final Map<String, Entry> parent, final String key) {
    final var entry = parent.get(key);
    if (entry instanceof final Entry.Context context) {
      return context;
    }
    final var fresh = new Entry.Context(new LinkedHashMap<>(), entry != null);
    parent.put(key, fresh);
    return fresh;
  }

  /**
   * Materializes a context as a snapshot: its own entries layered over the top level of the value
   * it shadows, so a key no mapping defined resolves to the shadowed value's key. A context that
   * replaced a value assigned by an earlier mapping shadows totally and stops the fall-through for
   * its whole subtree. Passing a {@code null} shadow skips the layering entirely — used by {@link
   * #snapshot()}, where the accumulated document must hold only what was mapped.
   *
   * <p>The copy is deep, and it has to be: a later mapping may still write into this context, and a
   * snapshot an earlier mapping already read must not see that write. It is iterative for the same
   * reason {@link MappingResultBuilder}'s writer is — a {@code zeebe:input} target path can have an
   * unbounded number of '.'-separated segments (ZeebeExpressionValidator's path pattern doesn't cap
   * it), and plain recursion here previously let a deeply-nested target throw an uncaught
   * StackOverflowError before NestingDepthValidator ever got a chance to reject the document
   * gracefully.
   */
  private static ContextValue.Structure materialize(
      final Map<String, Entry> rootEntries, final @Nullable DirectBuffer rootShadowed) {
    final Map<String, ContextValue> root = new LinkedHashMap<>();
    final Deque<ContextCopy> pending = new ArrayDeque<>();
    pending.push(new ContextCopy(rootEntries, rootShadowed, root));

    while (!pending.isEmpty()) {
      final var copy = pending.pop();
      final var shadowedEntries = propertiesOf(copy.shadowed());
      // the shadowed value's keys first: a key the context also defines then overwrites it in
      // place, keeping the shadowed key's position
      shadowedEntries.forEach(
          (key, value) -> copy.into().put(key, new ContextValue.MsgPack(value)));

      for (final var entry : copy.from().entrySet()) {
        final var key = entry.getKey();
        switch (entry.getValue()) {
          case final Entry.Context context -> {
            final Map<String, ContextValue> nested = new LinkedHashMap<>();
            copy.into().put(key, new ContextValue.Structure(nested));
            pending.push(
                new ContextCopy(
                    context.entries(),
                    context.replacedEarlierValue() ? null : shadowedEntries.get(key),
                    nested));
          }
          case Entry.Value(final var value) -> copy.into().put(key, value);
        }
      }
    }
    return new ContextValue.Structure(root);
  }

  /**
   * One entry of the accumulated tree: either a value at a whole name, or a nested context built by
   * one or more dotted targets. Never a poisoned entry: only output mappings can produce one.
   */
  private sealed interface Entry {
    record Value(ContextValue value) implements Entry {}

    /**
     * @param entries the context's own entries: a nested {@link Context} or a {@link Value}
     * @param replacedEarlierValue whether this context replaced a value an earlier mapping assigned
     *     rather than being created from nothing. Such a context never falls through to the value
     *     it replaced on a read, because that earlier assignment already replaced whatever the
     *     scope gave the name, and re-creating the context is a fresh start (structural last-wins)
     *     rather than a merge into what it dropped.
     */
    record Context(Map<String, Entry> entries, boolean replacedEarlierValue) implements Entry {}
  }

  /**
   * One context still to be copied: the accumulated entries to read, the scope value they layer
   * over ({@code null} for none), and the map to write them into.
   *
   * <p>{@code into} is installed in its parent before the copy is queued, so a parent's key order
   * is fixed when a nested context is <em>discovered</em>, not when it is filled — which is why
   * draining the stack in any order still produces the same document. Each copy is queued once and
   * consumed once.
   *
   * @param from the accumulated entries to copy
   * @param shadowed the scope value this context layers over, or {@code null} to skip layering
   * @param into the destination map, already installed in its parent
   */
  private record ContextCopy(
      Map<String, Entry> from, @Nullable DirectBuffer shadowed, Map<String, ContextValue> into) {}
}
