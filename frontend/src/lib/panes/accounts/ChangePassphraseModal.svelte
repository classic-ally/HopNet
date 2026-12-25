<script lang="ts">
    import Modal from '../../primitives/Modal.svelte';
    import Button from '../../Button.svelte';
    import PassphraseDisplayContent from '../../primitives/PassphraseDisplayContent.svelte';
    import PassphraseVerifyContent from '../../primitives/PassphraseVerifyContent.svelte';
    import StatusSpinner from '../../primitives/StatusSpinner.svelte';
    import { mergeStatusWords, AUTH } from '../../primitives/statusWords';
    import PassphraseInput from '../setup/PassphraseInput.svelte';
    import { startPassphraseChange, confirmPassphraseChange } from '../../api/accounts';

    interface ChangePassphraseModalProps {
        isOpen: boolean;
        onClose: () => void;
        onChanged: () => void;
        start?: (current: string) => Promise<string>;
        confirm?: (passphrase: string) => Promise<void>;
    }

    let {
        isOpen,
        onClose,
        onChanged,
        start = startPassphraseChange,
        confirm = confirmPassphraseChange
    }: ChangePassphraseModalProps = $props();

    const WORDS = mergeStatusWords(AUTH);

    let step: 'current' | 'show' | 'verify' = $state('current');
    let current = $state('');
    let passphrase = $state('');
    let loading = $state(false);
    let error = $state('');
    let verifyRef: PassphraseVerifyContent = $state() as PassphraseVerifyContent;

    function handleClose() {
        if (loading) return;
        step = 'current';
        current = '';
        passphrase = '';
        error = '';
        onClose();
    }

    async function run(work: () => Promise<void>) {
        loading = true;
        error = '';
        try {
            await work();
        } catch (err) {
            error = err instanceof Error ? err.message : 'Failed to change passphrase';
        } finally {
            loading = false;
        }
    }

    function handleStart() {
        return run(async () => {
            passphrase = await start(current);
            current = '';
            step = 'show';
        });
    }

    async function handleConfirm() {
        if (!verifyRef.verify()) return;
        await run(() => confirm(passphrase));
        if (!error) {
            onChanged();
            handleClose();
        }
    }

    const title = $derived(
        step === 'current' ? 'Change Passphrase' :
        step === 'show' ? 'Save Your New Passphrase' :
        'Verify New Passphrase'
    );
</script>

{#if isOpen}
    <Modal {title} size="sm" onClose={handleClose} {loading} {error}>
        {#snippet content()}
            <div class="space-y-4">
                {#if step === 'current'}
                    <p class="text-muted text-sm">
                        Enter your current passphrase. You will get a new one, and other devices will need to be paired again.
                    </p>
                    <PassphraseInput bind:value={current} />
                {:else if step === 'show'}
                    <p class="text-muted text-sm">
                        Write this passphrase down. It cannot be recovered if lost. Your current one keeps working until you finish the next step.
                    </p>
                    <PassphraseDisplayContent {passphrase} />
                {:else}
                    <p class="text-muted text-sm">
                        Enter the following words from your new passphrase. It replaces the old one right after.
                    </p>
                    <PassphraseVerifyContent {passphrase} bind:this={verifyRef} />
                {/if}
            </div>
        {/snippet}

        {#snippet footer()}
            <div class="flex items-center justify-end gap-2">
                {#if loading}
                    <StatusSpinner words={WORDS} />
                {/if}
                <Button
                    icon="i-carbon-close"
                    text="Cancel"
                    onClick={handleClose}
                    disabled={loading}
                />
                {#if step === 'current'}
                    <Button
                        icon="i-carbon-arrow-right"
                        text="Continue"
                        onClick={handleStart}
                        disabled={loading || !current.trim()}
                    />
                {:else if step === 'show'}
                    <Button
                        icon="i-carbon-checkmark"
                        text="I've written it down"
                        onClick={() => (step = 'verify')}
                    />
                {:else}
                    <Button
                        icon="i-carbon-checkmark"
                        text="Change passphrase"
                        onClick={handleConfirm}
                        disabled={loading}
                    />
                {/if}
            </div>
        {/snippet}
    </Modal>
{/if}
