// Cloudflare Worker + Durable Object (SQLite) entrypoint for Chaos House.
import { DurableObject } from 'cloudflare:workers';
import { migrate } from '../server/schema.js';
import { createDoSqliteAdapter } from './sqlite-adapter.js';
import { createHouseHandler } from './house-core.js';

export class HouseDO extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.db = createDoSqliteAdapter(ctx.storage);
    // Run schema migration synchronously before createHouseHandler (which queries `users` in House's constructor).
    migrate(this.db);
    this.handler = createHouseHandler({
      db: this.db,
      env,
      createWebSocketPair: () => {
        const pair = new WebSocketPair();
        return [pair[0], pair[1]];
      },
    });
  }

  fetch(request) {
    return this.handler.fetch(request);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith('/api/') || url.pathname === '/ws') {
      const id = env.HOUSE.idFromName('default');
      const stub = env.HOUSE.get(id);
      return stub.fetch(request);
    }

    // Serve static Vite build from Cloudflare Workers Static Assets.
    if (env.ASSETS) {
      return env.ASSETS.fetch(request);
    }
    return new Response('Assets binding not configured', { status: 500 });
  },
};
