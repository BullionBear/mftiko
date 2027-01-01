// The colour of a state's dot (DESIGN.md). A state the API adds fails the type check here until it has a tone.
import type { Dependency, SessionDetail, Worker } from './api';

/** ok: working. wait: on its way, or trying again. bad: somebody has to look. off: nothing is running, as intended. */
export type Tone = 'ok' | 'wait' | 'bad' | 'off';

type Phase = NonNullable<SessionDetail['status']>['phase'];
export type StateValue = Phase | Dependency['state'] | Worker['phase'];

const tones: Record<StateValue, Tone> = {
	// A session's phase.
	pending: 'wait',
	waiting: 'wait',
	starting: 'wait',
	running: 'ok',
	stopping: 'wait',
	restarting: 'wait',
	done: 'off',
	failed: 'bad',
	// A feed's or an account's state; it shares pending.
	silent: 'wait',
	ready: 'ok',
	rejected: 'bad',
	dead: 'bad',
	// A worker's phase; it shares starting, running and stopping.
	backoff: 'wait',
	exited: 'off',
	lost: 'bad'
};

export function toneOf(value: StateValue): Tone {
	return tones[value];
}
