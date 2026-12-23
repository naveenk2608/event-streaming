/** Toxiproxy's HTTP API (Docker Compose and the CI service publish it on 8474). */
export const toxiproxyUrl = process.env.TRIB_TOXIPROXY_URL ?? 'http://127.0.0.1:8474';

/** The first proxy listen port; Compose and CI publish 26001-26010 from the Toxiproxy container. */
export const toxiproxyFirstPort = Number(process.env.TRIB_TOXIPROXY_FIRST_PORT ?? 26001);

/** How the Toxiproxy container reaches services in the test process on the host. */
export const toxiproxyUpstreamHost = process.env.TRIB_TOXIPROXY_UPSTREAM_HOST ?? 'host.docker.internal';

/**
 * The interface in-process brokers must listen on to be reachable from the Toxiproxy container. Docker
 * Desktop (Windows, macOS) forwards host.docker.internal to the host's loopback; on Linux it is the
 * bridge gateway, so brokers there must listen on every interface.
 */
export const brokerBindHostForToxiproxy = process.platform === 'linux' ? '0.0.0.0' : '127.0.0.1';

export interface Toxic {
  name: string;
  type: string;
  stream: 'upstream' | 'downstream';
  toxicity: number;
  attributes: Record<string, number>;
}

/** A thin client for the Toxiproxy API. */
export class Toxiproxy {
  constructor(readonly url = toxiproxyUrl) {}

  private async call(method: string, path: string, body?: unknown, allow404 = false): Promise<void> {
    let res: Response;
    try {
      res = await fetch(`${this.url}${path}`, {
        method,
        headers: { 'content-type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    } catch (err) {
      throw new Error(
        `Toxiproxy is not reachable at ${this.url}; start it with docker compose -f docker/docker-compose.yml up -d`,
        { cause: err },
      );
    }
    if (res.ok || (allow404 && res.status === 404)) return;
    throw new Error(`Toxiproxy ${method} ${path}: ${res.status} ${await res.text()}`);
  }

  /** (Re)creates a proxy listening on `listenPort` inside the container and forwarding to `upstream`. */
  async createProxy(name: string, listenPort: number, upstream: string): Promise<void> {
    await this.deleteProxy(name);
    await this.call('POST', '/proxies', { name, listen: `0.0.0.0:${listenPort}`, upstream, enabled: true });
  }

  async deleteProxy(name: string): Promise<void> {
    await this.call('DELETE', `/proxies/${encodeURIComponent(name)}`, undefined, true);
  }

  /**
   * Disabling a proxy closes its connections and refuses new ones: a clean network partition of that
   * link. Enabling it again heals the link.
   */
  async setEnabled(name: string, enabled: boolean): Promise<void> {
    await this.call('POST', `/proxies/${encodeURIComponent(name)}`, { enabled });
  }

  async addToxic(proxy: string, toxic: Toxic): Promise<void> {
    await this.call('POST', `/proxies/${encodeURIComponent(proxy)}/toxics`, toxic);
  }

  async removeToxic(proxy: string, toxic: string): Promise<void> {
    await this.call(
      'DELETE',
      `/proxies/${encodeURIComponent(proxy)}/toxics/${encodeURIComponent(toxic)}`,
      undefined,
      true,
    );
  }
}
