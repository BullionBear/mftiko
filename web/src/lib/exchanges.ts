// Which exchange a venue belongs to, for its mark (E10-D131). An account says so itself, in `exchange`.

/** The exchange of a venue's name, spelled as an account's `exchange`: BinanceUM is binance. A venue we do not know is its own. */
export function exchangeOfVenue(venue: string): string {
	return venue.startsWith('Binance') ? 'binance' : venue.toLowerCase();
}

/** A feed is `<topic>.<Venue>_<Category>_<SYMBOL>` (E02-D003). Undefined when it is not: the deploy form takes any text. */
export function exchangeOfFeed(feed: string): string | undefined {
	const venue = /^[^.]+\.([A-Za-z][A-Za-z0-9]*)_/.exec(feed)?.[1];
	return venue && exchangeOfVenue(venue);
}

/** The exchanges of some feeds, each once, in the order they first come. */
export function exchangesOf(feeds: { feed: string }[]): string[] {
	return [...new Set(feeds.map(({ feed }) => exchangeOfFeed(feed)).filter((name) => name !== undefined))];
}
