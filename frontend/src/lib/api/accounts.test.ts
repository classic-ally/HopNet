import { describe, expect, it } from 'vitest';
import { rekeyRemaining, waitingFor, type RekeyStatus } from './accounts';

const settled: RekeyStatus = { generation: 2, post_quantum: true, older: [], waiting_libraries: [] };

describe('rekeyRemaining', () => {
    // Should: add up what every older generation still holds.
    // Should not: count share names, which can wait forever for an answer.
    it('counts what the re-keying has left to move', () => {
        const status: RekeyStatus = {
            ...settled,
            older: [
                { generation: 1, remaining: { blob: 3 } },
                { generation: 0, remaining: { blob: 4, photo_metadata: 5, drive_share_name: 1 } },
            ],
        };
        expect(rekeyRemaining(status)).toBe(12);
        expect(rekeyRemaining(settled)).toBe(0);
    });
});

describe('waitingFor', () => {
    // Should: name everyone the libraries wait for, once each.
    it('names each person once', () => {
        const status: RekeyStatus = {
            ...settled,
            waiting_libraries: [
                { library_id: 'a', waiting_for: ['sam', 'kim'] },
                { library_id: 'b', waiting_for: ['sam'] },
            ],
        };
        expect(waitingFor(status)).toEqual(['kim', 'sam']);
        expect(waitingFor(settled)).toEqual([]);
    });
});
