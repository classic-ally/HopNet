import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { joinStep } from './joinSteps';
import { poll } from './poll';
import { liveSetupApi, TRANSPORT_FAILURE } from '../../api/setup';

describe('joinStep', () => {
    // Should: follow the stages in order
    it('follows the stages', () => {
        expect(joinStep({ stage: 'connecting' })).toBe(0);
        expect(joinStep({ stage: 'downloading', percent: 3 })).toBe(1);
        expect(joinStep({ stage: 'importing' })).toBe(2);
    });

    // Should: stay at the step a failed attempt had reached
    // Should: work that step out from the download after a page load
    it('stays put while retrying', () => {
        expect(joinStep({ stage: 'retrying', percent: 62 }, 2)).toBe(2);
        expect(joinStep({ stage: 'retrying', percent: 0 })).toBe(1);
        expect(joinStep({ stage: 'retrying' })).toBe(0);
    });
});

describe('poll', () => {
    beforeEach(() => { vi.useFakeTimers(); });
    afterEach(() => { vi.useRealTimers(); });

    // Should: ask again only once the last answer is in
    // Should: stop when told the work is done
    it('never overlaps and ends when done', async () => {
        let answer: (done: boolean) => void = () => {};
        const ask = vi.fn(() => new Promise<boolean>((resolve) => { answer = resolve; }));
        poll(ask, 1000);
        await vi.advanceTimersByTimeAsync(5000);
        expect(ask).toHaveBeenCalledTimes(1);

        answer(false);
        await vi.advanceTimersByTimeAsync(1000);
        expect(ask).toHaveBeenCalledTimes(2);

        answer(true);
        await vi.advanceTimersByTimeAsync(5000);
        expect(ask).toHaveBeenCalledTimes(2);
    });

    // Should not: ask again after it was stopped mid-request
    it('stops', async () => {
        const ask = vi.fn(async () => false);
        const stop = poll(ask, 1000);
        stop();
        await vi.advanceTimersByTimeAsync(5000);
        expect(ask).toHaveBeenCalledTimes(1);
    });
});

describe('fetchJoinStatus', () => {
    afterEach(() => { vi.unstubAllGlobals(); });

    const answering = (response: () => Promise<Response>) => {
        vi.stubGlobal('fetch', vi.fn(response));
        return liveSetupApi.fetchJoinStatus();
    };

    // Should: read the progress of a node that is joining
    // Should: read a health answer without it, as older nodes give, as not joining
    // Should: report a busy or silent node as a failure, not as joined
    it('reads the health answer', async () => {
        const joining = { stage: 'downloading', percent: 62 };
        expect(await answering(async () => Response.json({ version: 'x', parked: false, joining })))
            .toEqual({ ok: true, joining });
        expect(await answering(async () => Response.json({ version: 'x', parked: false })))
            .toEqual({ ok: true, joining: null });
        expect(await answering(async () => new Response('', { status: 503 })))
            .toEqual({ ok: false, status: 503 });
        expect(await answering(async () => { throw new Error('refused'); }))
            .toEqual({ ok: false, status: TRANSPORT_FAILURE, detail: 'refused' });
    });
});
