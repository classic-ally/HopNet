import { writable } from 'svelte/store';
import { API_BASE_URL, authenticatedFetch, replaceSession } from '../stores';
import type { UserInfo } from './shares';
import type { SelfUserInfo, OnboardingFlag } from '../types';

export type { UserInfo };

export async function fetchAccounts(): Promise<UserInfo[]> {
    const response = await authenticatedFetch(`${API_BASE_URL}/users`);
    if (!response.ok) throw new Error(`Failed to fetch users: ${response.status}`);
    return response.json();
}

export async function fetchCurrentUser(): Promise<SelfUserInfo> {
    const response = await authenticatedFetch(`${API_BASE_URL}/users/me`);
    if (!response.ok) throw new Error(`Failed to fetch current user: ${response.status}`);
    return response.json();
}

/// PUT /users/me/onboarding — flip the onboarding bitfield. `set` bits are
/// OR'd in, `clear` bits are AND-NOT'd. Idempotent. Replicated via consensus.
export async function setOnboardingFlags(set: OnboardingFlag[], clear: OnboardingFlag[]): Promise<void> {
    const response = await authenticatedFetch(`${API_BASE_URL}/users/me/onboarding`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ set, clear }),
    });
    if (!response.ok) throw new Error(`Failed to set onboarding flags: ${response.status}`);
}

export async function updateProfile(fields: { first_name?: string | null; last_name?: string | null }): Promise<Response> {
    return authenticatedFetch(`${API_BASE_URL}/users/me/profile`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(fields),
    });
}

export async function uploadAvatar(blob: Blob): Promise<Response> {
    const formData = new FormData();
    formData.append('avatar', blob);
    return authenticatedFetch(`${API_BASE_URL}/users/me/avatar`, {
        method: 'PUT',
        body: formData,
    });
}

export async function createAccount(username: string): Promise<{ passphrase: string }> {
    const response = await authenticatedFetch(`${API_BASE_URL}/users`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username }),
    });
    if (!response.ok) {
        const errorText = await response.text();
        throw new Error(errorText || `Failed to create account: ${response.status}`);
    }
    return response.json();
}

async function postPassphrase(path: string, passphrase: string): Promise<Response> {
    const response = await authenticatedFetch(`${API_BASE_URL}/rekey/${path}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ passphrase }),
    });
    if (!response.ok) {
        const reason = await response.text();
        throw new Error(reason || `Failed to change passphrase: ${response.status}`);
    }
    return response;
}

/// First half of a passphrase change: prove the current one, get the new one.
/// Nothing has changed until it is confirmed.
export async function startPassphraseChange(current: string): Promise<string> {
    const response = await postPassphrase('passphrase', current);
    return (await response.json()).passphrase;
}

/// Second half. Every other session ends, and this one goes on with a new token.
export async function confirmPassphraseChange(passphrase: string): Promise<void> {
    await replaceSession(async () => {
        const response = await postPassphrase('passphrase/confirm', passphrase);
        return (await response.json()).token;
    });
}

export interface RekeyStatus {
    generation: number;
    /// Whether new data is sealed post-quantum. If not, this user has to change
    /// their passphrase.
    post_quantum: boolean;
    older: { generation: number; remaining: Record<string, number> }[];
    /// Shared photo libraries that stay classical because of someone else.
    waiting_libraries: { library_id: string; waiting_for: string[] }[];
}

/// The latest answer, shared by everything that shows it.
export const rekeyStatusStore = writable<RekeyStatus | null>(null);

export async function fetchRekeyStatus(): Promise<RekeyStatus> {
    const response = await authenticatedFetch(`${API_BASE_URL}/rekey/status`);
    if (!response.ok) throw new Error(`Failed to fetch re-key status: ${response.status}`);
    const status: RekeyStatus = await response.json();
    rekeyStatusStore.set(status);
    return status;
}

/// How many keys are still waiting to move to the newest passphrase. Names of
/// shares from older versions are left out: they wait for the share to be
/// answered, not for the re-keying.
export function rekeyRemaining(status: RekeyStatus): number {
    return status.older
        .flatMap((older) => Object.entries(older.remaining))
        .filter(([holder]) => holder !== 'drive_share_name')
        .reduce((sum, [, count]) => sum + count, 0);
}

/// Who has to change their passphrase before all of this user's shared photo
/// libraries can be protected, each named once.
export function waitingFor(status: RekeyStatus): string[] {
    return [...new Set(status.waiting_libraries.flatMap((library) => library.waiting_for))].sort();
}
