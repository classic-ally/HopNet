import { describe, expect, it } from 'vitest';
import { rekeyRemaining, type RekeyStatus } from './accounts';

describe('rekeyRemaining', () => {
    // Should: add up what every older generation still holds.
    // Should not: count share names, which can wait forever for an answer.
    it('counts what the re-keying has left to move', () => {
        const status: RekeyStatus = {
            generation: 2,
            older: [
                { generation: 1, remaining: { blob: 3 } },
                { generation: 0, remaining: { blob: 4, photo_metadata: 5, drive_share_name: 1 } },
            ],
        };
        expect(rekeyRemaining(status)).toBe(12);
        expect(rekeyRemaining({ generation: 0, older: [] })).toBe(0);
    });
});
