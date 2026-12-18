export const OPENBOT_APP_NAME = "OpenBot";
export const MAC_FORK_APP_NAME = "OpenBot (fork)";
export const OPENBOT_BUNDLE_IDENTIFIER = "app.openbot.desktop";
export const MAC_FORK_BUNDLE_IDENTIFIER = "uz.lexanalyticsgroup.openbot.fork";

export function mainAppName(input: { packagedName: string; isPackaged: boolean; platform: NodeJS.Platform }): string {
  return input.isPackaged && input.platform === "darwin" && input.packagedName === MAC_FORK_APP_NAME
    ? MAC_FORK_APP_NAME
    : OPENBOT_APP_NAME;
}

export function packagedBundleIdentifier(appName: string): string {
  return appName === MAC_FORK_APP_NAME ? MAC_FORK_BUNDLE_IDENTIFIER : OPENBOT_BUNDLE_IDENTIFIER;
}
