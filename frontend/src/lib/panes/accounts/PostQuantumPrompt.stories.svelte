<script module lang="ts">
    import { defineMeta } from '@storybook/addon-svelte-csf';
    import PostQuantumPrompt from './PostQuantumPrompt.svelte';

    const { Story } = defineMeta({
        title: 'Panes/Accounts/PostQuantumPrompt',
        component: PostQuantumPrompt,
        argTypes: {
            onChange: { action: 'onChange', description: 'Called to change the passphrase' },
            onDismiss: { action: 'onDismiss', description: 'Called to hide the prompt' },
        }
    });
</script>

<Story name="Default" args={{ onChange: () => {}, onDismiss: () => {} }}>
    {#snippet template(args)}
        <div class="p-5 max-w-sm">
            <PostQuantumPrompt {...args} />
        </div>
    {/snippet}
</Story>
