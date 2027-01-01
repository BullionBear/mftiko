import assert from 'node:assert/strict';
import { test } from 'node:test';
import { exchangeOfFeed, exchangesOf } from './src/lib/exchanges.ts';

test('the exchange of a feed, from its venue', () => {
	assert.equal(exchangeOfFeed('trade.Binance_Spot_BTCUSDT'), 'binance');
	assert.equal(exchangeOfFeed('orderbook_delta.BinanceUM_Perp_BTCUSDT'), 'binance');
	assert.equal(exchangeOfFeed('kline_1m.Okx_Perp_BTCUSDT'), 'okx');
	assert.equal(exchangeOfFeed('bestquote.Bybit_Spot_BTCUSDT'), 'bybit');
	assert.equal(exchangeOfFeed('l3.Ibkr_Stock_AAPL'), 'ibkr');
});

test('text that is not a feed has no exchange', () => {
	for (const text of ['', 'trade', 'trade.', 'Binance_Spot_BTCUSDT', 'trade.BTCUSDT']) assert.equal(exchangeOfFeed(text), undefined);
});

test('each exchange once, in the order they first come', () => {
	const feeds = ['trade.Bybit_Perp_SOLUSDT', 'trade.BinanceUM_Perp_SOLUSDT', 'x', 'trade.Binance_Spot_SOLUSDT'].map((feed) => ({ feed }));
	assert.deepEqual(exchangesOf(feeds), ['bybit', 'binance']);
});
