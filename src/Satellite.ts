import type { ScopedLogger } from "@ayako/utility";
import { REST } from "@discordjs/rest";
import { WebSocketManager, WebSocketShardEvents } from "@discordjs/ws";
import {
 GatewayCloseCodes,
 GatewayDispatchEvents,
 GatewayOpcodes,
 Routes,
 type GatewayDispatchPayload,
 type GatewayPresenceUpdateData,
} from "discord-api-types/v10";

import { forwardedEvents, satelliteIntents } from "./constants.js";
import type Manager from "./Manager.js";

export default class Satellite {
 private ws?: WebSocketManager;
 private presenceKey: string;
 private guildIds: Set<string>;
 private shardCount = 1;
 private shardKey = "0";
 dead = false;

 constructor(
  private readonly manager: Manager,
  readonly botId: string,
  readonly cipher: string,
  private readonly token: string,
  private presence: GatewayPresenceUpdateData,
  private readonly logger: ScopedLogger,
  guilds: readonly string[] = [],
 ) {
  this.presenceKey = JSON.stringify(presence);
  this.guildIds = new Set(guilds);
 }

 applyGuilds = (guilds: readonly string[]): boolean => {
  const next = new Set(guilds);
  const unchanged =
   next.size === this.guildIds.size && [...next].every((id) => this.guildIds.has(id));
  if (unchanged) return false;

  const before = this.shardKey;
  this.guildIds = next;
  this.shardKey = this.shardsFor([...next]).join(",");

  return this.shardKey !== before;
 };

 private shardsFor = (guilds: readonly string[]): number[] => {
  if (this.shardCount <= 1) return [0];

  return [
   ...new Set(
    guilds
     .filter((guild) => /^\d+$/.test(guild))
     .map((guild) => Number((BigInt(guild) >> 22n) % BigInt(this.shardCount))),
   ),
  ].sort((left, right) => left - right);
 };

 private resolveShards = async (
  rest: REST,
 ): Promise<{ shardCount: number; shardIds: number[] }> => {
  const single = { shardCount: 1, shardIds: [0] };
  if (!this.guildIds.size) return single;

  const info = (await rest.get(Routes.gatewayBot()).catch(() => null)) as {
   shards?: number;
  } | null;

  this.shardCount = info?.shards ?? 1;
  if (this.shardCount <= 1) return single;

  const shardIds = this.shardsFor([...this.guildIds]);
  this.shardKey = shardIds.join(",");
  const shardCount = this.shardCount;

  this.logger.debug(
   `[Satellite ${this.botId}] ${shardCount} shards, holding ${shardIds.join(", ")}`,
  );

  return { shardCount, shardIds };
 };

 connect = async (): Promise<void> => {
  const rest = new REST({
   api: `http://${this.manager.local ? "localhost" : "nirn"}:8080/api`,
  }).setToken(this.token);

  const { shardCount, shardIds } = await this.resolveShards(rest);

  this.ws = new WebSocketManager({
   rest,
   intents: satelliteIntents,
   shardCount,
   shardIds,
   initialPresence: this.presence,
  });
  this.ws.setToken(this.token);

  this.ws.on(
   WebSocketShardEvents.Dispatch,
   (payload: GatewayDispatchPayload) => {
    this.onDispatch(payload);
   },
  );
  this.ws.on(WebSocketShardEvents.Closed, (code: number) =>
   this.onClosed(code),
  );
  this.ws.on(WebSocketShardEvents.Error, (error: unknown) => {
   this.logger.error(`[Satellite ${this.botId}] socket error:`, error);
  });

  await this.ws.connect();
  this.logger.debug(`[Satellite ${this.botId}] connected`);
 };

 applyPresence = async (presence: GatewayPresenceUpdateData): Promise<void> => {
  const key = JSON.stringify(presence);
  if (key === this.presenceKey) return;

  this.presence = presence;
  this.presenceKey = key;

  try {
   await this.ws?.send(0, { op: GatewayOpcodes.PresenceUpdate, d: presence });
  } catch (error) {
   this.logger.error(
    `[Satellite ${this.botId}] presence update failed:`,
    error,
   );
  }
 };

 dispose = async (): Promise<void> => {
  try {
   await this.ws?.destroy({ reason: "satellite disposed" });
  } catch (error) {
   this.logger.error(`[Satellite ${this.botId}] dispose failed:`, error);
  }
 };

 private isMine = (payload: GatewayDispatchPayload): boolean => {
  const { guild_id: guildId } = payload.d as { guild_id?: string };

  return !guildId || this.guildIds.has(guildId);
 };

 private onDispatch = (payload: GatewayDispatchPayload): void => {
  if (!forwardedEvents.has(payload.t)) return;
  if (!this.isMine(payload)) return;

  const data =
   payload.t === GatewayDispatchEvents.InteractionCreate
    ? payload.d
    : { ...payload.d, recipientId: this.botId };

  this.manager.publish(payload.t, JSON.stringify(data));
 };

 private onClosed = (code: number): void => {
  if (
   code !== GatewayCloseCodes.AuthenticationFailed &&
   code !== GatewayCloseCodes.DisallowedIntents
  ) {
   return;
  }

  this.logger.warn(
   `[Satellite ${this.botId}] auth-class close ${code}; invalidating`,
  );
  this.dead = true;
  void this.dispose();
  this.manager.onInvalid(this);
 };
}
