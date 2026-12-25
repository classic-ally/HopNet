<script module lang="ts">
    import { defineMeta } from '@storybook/addon-svelte-csf';
    import ChangePassphraseModal from './ChangePassphraseModal.svelte';

    const { Story } = defineMeta({
        title: 'Panes/Accounts/ChangePassphraseModal',
        component: ChangePassphraseModal,
        argTypes: {
            isOpen: { control: 'boolean', description: 'Whether the modal is open' },
            onClose: { action: 'onClose', description: 'Called when modal closes' },
            onChanged: { action: 'onChanged', description: 'Called once the passphrase has changed' },
        }
    });
</script>

<script lang="ts">
    const words = 'acorn bacon cactus dagger eagle fabric gadget habitat';
</script>

<Story
    name="Default"
    args={{
        isOpen: true,
        onClose: () => {},
        onChanged: () => {},
        start: async () => words,
        confirm: async () => {},
    }}
>
    {#snippet template(args)}
        <ChangePassphraseModal {...args} />
    {/snippet}
</Story>

<Story
    name="Wrong passphrase"
    args={{
        isOpen: true,
        onClose: () => {},
        onChanged: () => {},
        start: async () => { throw new Error('That is not your current passphrase.'); },
    }}
>
    {#snippet template(args)}
        <ChangePassphraseModal {...args} />
    {/snippet}
</Story>
