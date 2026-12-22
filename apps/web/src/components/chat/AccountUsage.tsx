import type { ServerProvider, ServerProviderUsageWindow } from "@t3tools/contracts";
import {
  currentUsageWindow,
  planUsageWindows,
  remainingPercent,
  sortUsageWindows,
  tightestUsageWindow,
  usageLimitDisplayPercent,
} from "@t3tools/shared/usageLimits";
import { useGT } from "gt-react";

import { useNowMinute } from "../../hooks/useNowMinute";
import { useClientSettings } from "../../hooks/useSettings";
import { cn } from "../../lib/utils";
import type { ProviderInstanceEntry } from "../../providerInstances";
import { limitTone, limitValueColor } from "./ThreadDetailsUsage.logic";

/** Whether `AccountUsageLine` has more to say than the instance's own name. */
export function reportsAccount({ auth, usageLimits }: ServerProvider): boolean {
  return auth.email !== undefined || (usageLimits?.windows.length ?? 0) > 0;
}

/**
 * An account's sign-in and allowances as text. `percent` and `text` read the allowance that limits
 * `model`, or the account's default model when it does not offer that one.
 */
export function useAccountUsage(provider: ServerProvider, model: string) {
  const gt = useGT();
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const showUsed = useClientSettings((settings) => settings.usageLimitsShowUsed);
  const { auth, driver, models, usageLimits } = provider;
  const shown = (window: ServerProviderUsageWindow) =>
    usageLimitDisplayPercent(remainingPercent(window), showUsed);
  const offered =
    models.find((entry) => entry.slug === model || entry.aliases?.includes(model)) ??
    models.find((entry) => entry.isDefault) ??
    models[0];
  const tightest = offered ? tightestUsageWindow(provider, now, offered.slug) : null;
  const tone = tightest && limitTone(remainingPercent(tightest), false);
  const windows = sortUsageWindows(driver, planUsageWindows(driver, usageLimits?.windows ?? []));
  return {
    percent: tightest && `${shown(tightest)}%`,
    text:
      tightest &&
      (showUsed
        ? gt`${{ used: shown(tightest) }}% used`
        : gt`${{ remaining: shown(tightest) }}% left`),
    color: tone ? limitValueColor(tone) : "text-muted-foreground",
    details: [
      ...(auth.email ? [auth.email] : []),
      ...windows.map((window) => {
        const { label } = window;
        const percent = shown(currentUsageWindow(window, now));
        return showUsed
          ? gt`${{ label }}: ${{ used: percent }}% used`
          : gt`${{ label }}: ${{ remaining: percent }}% left`;
      }),
    ],
  };
}

/** Names the account whose models the picker lists, with what it has left. */
export function AccountUsageLine({
  entry,
  model,
}: {
  readonly entry: ProviderInstanceEntry;
  readonly model: string;
}) {
  const usage = useAccountUsage(entry.snapshot, model);
  return (
    <div className="flex shrink-0 items-center gap-3 px-3 pt-2 text-xs text-muted-foreground">
      <span className="min-w-0 truncate">{entry.snapshot.auth.email ?? entry.displayName}</span>
      <span className={cn("ms-auto shrink-0 tabular-nums", usage.color)}>{usage.text}</span>
    </div>
  );
}
