/** The target is a known private channel but its read key is not held by this client. */
export class MissingChannelKeyError extends Error {
  constructor(public readonly channelId: string) {
    super("missing private channel key");
    this.name = "MissingChannelKeyError";
  }
}
