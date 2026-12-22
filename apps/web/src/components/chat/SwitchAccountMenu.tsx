import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { queuedRunsOnThreadAccount } from "@t3tools/client-runtime/state/thread-workflows";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type {
  EnvironmentId,
  ModelSelection,
  ProjectId,
  ProviderInstanceId,
  ServerProvider,
  ServerSettings,
} from "@t3tools/contracts";
import { otherAccounts, rankAccounts } from "@t3tools/shared/usageLimits";
import { T, useGT } from "gt-react";

import { useComposerDraftStore } from "../../composerDraftStore";
import { useNowMinute } from "../../hooks/useNowMinute";
import { useStableCallback } from "../../hooks/useStableCallback";
import {
  resolveProviderInstanceInitials,
  shouldShowInstanceBadge,
  type ProviderInstanceEntry,
} from "../../providerInstances";
import { threadEnvironment } from "../../state/threads";
import { useOrchestrationCommand } from "../../state/use-orchestration-command";
import { InlineButton } from "../ui/button";
import { Menu, MenuItem, MenuItemDetail, MenuItemLabel, MenuPopup, MenuTrigger } from "../ui/menu";
import { useAccountUsage } from "./AccountUsage";
import { useComposerMenuProps } from "./composerEventScope";
import { ProviderInstanceIcon } from "./ProviderInstanceIcon";

// The prompt the server sends when it switches a limited thread by itself.
const CONTINUE_PROMPT = "Continue where you left off.";

/**
 * Moves a usage-limited thread to the account the user picks and continues there. Null when no
 * other account can take the thread.
 */
export function useSwitchAccountMenu(input: {
  readonly environmentId: EnvironmentId;
  /** Null unless the thread stopped on a usage limit and may change instances. */
  readonly thread: EnvironmentThreadShell | null;
  readonly projection: Parameters<typeof queuedRunsOnThreadAccount>[0] | null;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly instanceEntries: ReadonlyArray<ProviderInstanceEntry>;
  readonly settings: ServerSettings;
  readonly disabled: boolean;
  readonly sendMessage: (
    text: string,
    failureMessage: string,
    modelSelection: ModelSelection,
  ) => Promise<boolean>;
}) {
  const gt = useGT();
  const editQueuedRun = useOrchestrationCommand(threadEnvironment.editQueuedRun);
  const { environmentId, thread, projection, providers, settings, sendMessage } = input;
  const accountsFor = (selection: ModelSelection, projectId: ProjectId) =>
    otherAccounts({ selection, providers, settings, projectId });

  const switchTo = useStableCallback(async (instanceId: ProviderInstanceId) => {
    if (thread === null) return;
    const modelSelection = { ...thread.modelSelection, instanceId };
    if (!(await sendMessage(CONTINUE_PROMPT, gt`Could not resume thread.`, modelSelection))) return;
    const threadRef = scopeThreadRef(environmentId, thread.id);
    const drafts = useComposerDraftStore.getState();
    const draft = drafts.getComposerDraft(threadRef);
    const pick = draft?.activeProvider && draft.modelSelectionByProvider[draft.activeProvider];
    // An unsent model pick would take the next message back off the chosen account.
    if (pick) drafts.releaseModelSelection(threadRef, pick);
    drafts.setStickyModelSelection(modelSelection);
    // Moved any sooner, the queue would start ahead of the interrupted work.
    const queue = projection === null ? [] : queuedRunsOnThreadAccount(projection);
    const moved = queue.filter(({ run }) =>
      accountsFor(run.modelSelection, thread.projectId).some(
        (account) => account.instanceId === instanceId,
      ),
    );
    await Promise.all(
      moved.map(({ run, text }) =>
        editQueuedRun({
          environmentId,
          input: {
            threadId: thread.id,
            runId: run.id,
            text,
            modelSelection: { ...run.modelSelection, instanceId },
          },
        }),
      ),
    );
  });

  if (thread === null) return null;
  const accounts = accountsFor(thread.modelSelection, thread.projectId);
  if (accounts.length === 0) return null;
  return (
    <SwitchAccountMenu
      accounts={accounts}
      instanceEntries={input.instanceEntries}
      model={thread.modelSelection.model}
      disabled={input.disabled}
      onSelect={switchTo}
    />
  );
}

function SwitchAccountMenu({
  accounts,
  instanceEntries,
  model,
  disabled,
  onSelect,
}: {
  readonly accounts: ReadonlyArray<ServerProvider>;
  readonly instanceEntries: ReadonlyArray<ProviderInstanceEntry>;
  readonly model: string;
  readonly disabled: boolean;
  readonly onSelect: (instanceId: ProviderInstanceId) => Promise<void>;
}) {
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const composerMenuProps = useComposerMenuProps();
  return (
    <Menu>
      <MenuTrigger disabled={disabled} render={<InlineButton touchTarget="padded" />}>
        <T>Switch account</T>
      </MenuTrigger>
      <MenuPopup {...composerMenuProps} side="top" align="end">
        {rankAccounts(accounts, model, now).map(({ account, exhausted }) => (
          <SwitchAccountItem
            key={account.instanceId}
            account={account}
            instanceEntries={instanceEntries}
            model={model}
            disabled={exhausted}
            onSelect={onSelect}
          />
        ))}
      </MenuPopup>
    </Menu>
  );
}

function SwitchAccountItem({
  account,
  instanceEntries,
  model,
  disabled,
  onSelect,
}: {
  readonly account: ServerProvider;
  readonly instanceEntries: ReadonlyArray<ProviderInstanceEntry>;
  readonly model: string;
  readonly disabled: boolean;
  readonly onSelect: (instanceId: ProviderInstanceId) => Promise<void>;
}) {
  const usage = useAccountUsage(account, model);
  const entry = instanceEntries.find(({ instanceId }) => instanceId === account.instanceId);
  if (!entry) return null;
  return (
    <MenuItem disabled={disabled} onClick={() => void onSelect(account.instanceId)}>
      <ProviderInstanceIcon
        driverKind={entry.driverKind}
        displayName={entry.displayName}
        accentColor={entry.accentColor}
        acpRegistryAgentId={entry.acpRegistryAgentId}
        acpRegistryIconUrl={entry.acpRegistryIconUrl}
        showBadge={shouldShowInstanceBadge(entry, instanceEntries)}
        badgeText={resolveProviderInstanceInitials(entry, instanceEntries)}
        className="h-4"
        size="compact"
        iconClassName="size-4"
        indicatorBackground="var(--popover)"
      />
      <MenuItemLabel>{account.auth.email ?? entry.displayName}</MenuItemLabel>
      {usage.text ? <MenuItemDetail>{usage.text}</MenuItemDetail> : null}
    </MenuItem>
  );
}
