import {it} from '@effect/vitest';
import {Duration, Effect, Layer, Schema} from 'effect';
import * as KeyValueStore from 'effect/persistence/KeyValueStore';
import {TestClock} from 'effect/testing';
import {DurableClock, Workflow} from 'effect/workflow';
import * as WorkflowEngine from 'effect/workflow/WorkflowEngine';
import {describe, expect} from 'vitest';

import {type EffectWorkflowMessage, make} from '../src/LambdaWorkflowEngine.js';
import {EffectWorkflowStorageKvLive} from '../src/MemoryWorkflowStorage.live.js';

const TwoSleepsWorkflow = Workflow.make('TwoSleeps', {
  payload: {id: Schema.String},
  success: Schema.String,
  idempotencyKey: ({id}) => id,
});

const TwoSleepsWorkflowLive = TwoSleepsWorkflow.toLayer(
  Effect.fnUntraced(function* () {
    yield* DurableClock.sleep({name: 'first', duration: Duration.hours(1)});
    yield* DurableClock.sleep({name: 'second', duration: Duration.hours(2)});
    return 'done';
  }),
);

// Records every message the engine sends, and pumps them by hand: a RunClock moves the TestClock to its wakeUpAt,
// as the queue's delivery delay would.
const runToCompletion = Effect.fnUntraced(function* (id: string) {
  const sent: Array<EffectWorkflowMessage> = [];
  const {engine, processMessage} = yield* make(message => Effect.sync(() => void sent.push(message)));

  return yield* Effect.gen(function* () {
    yield* TwoSleepsWorkflow.execute({id}, {discard: true});

    for (let index = 0; index < sent.length; index++) {
      const message = sent[index];
      if (message._tag === 'RunClock') {
        yield* TestClock.setTime(Math.max(message.wakeUpAt, yield* Effect.clockWith(clock => clock.currentTimeMillis)));
      }
      yield* processMessage(message);
    }

    const result = yield* TwoSleepsWorkflow.poll(yield* TwoSleepsWorkflow.executionId({id}));
    return {sent, result};
  }).pipe(Effect.provide(TwoSleepsWorkflowLive), Effect.provideService(WorkflowEngine.WorkflowEngine, engine));
});

const TestLayer = EffectWorkflowStorageKvLive.pipe(Layer.provide(KeyValueStore.layerMemory));

describe('DurableClock on replay', () => {
  it.effect('schedules each durable sleep once, not again on every replay past it', () =>
    Effect.gen(function* () {
      const {sent, result} = yield* runToCompletion('two-sleeps');

      expect(result._tag === 'Some' && result.value._tag).toBe('Complete');
      expect(sent.filter(message => message._tag === 'RunClock').map(message => message.deferredName)).toEqual([
        'DurableClock/first',
        'DurableClock/second',
      ]);
    }).pipe(Effect.provide(TestLayer)),
  );
});
