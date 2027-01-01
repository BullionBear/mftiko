// The repositories sessions were made from (E10-D129). There is no catalog: a registry may not list its repositories.
import type { SessionRecord } from './api';

export type UsedRepository = {
	repository: string;
	/** When the newest of its sessions was made. */
	lastUsed: string;
};

/** Distinct repositories in the order they are first seen. Records come newest first, so the last used is first. */
export function usedRepositories(records: Pick<SessionRecord, 'created_at' | 'spec'>[]): UsedRepository[] {
	const lastUsed = new Map<string, string>();
	for (const { spec, created_at } of records) {
		const { repository } = spec.strategy;
		if (repository !== '' && !lastUsed.has(repository)) lastUsed.set(repository, created_at);
	}
	return [...lastUsed].map(([repository, at]) => ({ repository, lastUsed: at }));
}
