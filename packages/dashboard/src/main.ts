interface Broker {
  brokerId: number;
  host: string;
  port: number;
}

interface Partition {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
}

interface Topic {
  name: string;
  errorCode: number;
  partitions: Partition[];
}

interface Cluster {
  controllerId: number;
  controllerEpoch: number;
  brokers: Broker[];
  underReplicated: number;
  offline: number;
}

const app = document.querySelector<HTMLDivElement>('#app');
if (!app) throw new Error('Missing #app');

app.innerHTML = `
  <main>
    <header>
      <div>
        <p class="eyebrow">Tributary</p>
        <h1>Cluster operations</h1>
      </div>
      <div id="status" class="status">Connecting</div>
    </header>
    <section class="metrics">
      <article><span>Brokers</span><strong id="broker-count">-</strong></article>
      <article><span>Topics</span><strong id="topic-count">-</strong></article>
      <article><span>Under-replicated</span><strong id="under-replicated">-</strong></article>
      <article><span>Offline partitions</span><strong id="offline">-</strong></article>
    </section>
    <section>
      <h2>Brokers</h2>
      <div id="brokers" class="cards"></div>
    </section>
    <section>
      <h2>Partitions</h2>
      <div id="topics" class="topics"></div>
    </section>
  </main>
`;

const style = document.createElement('style');
style.textContent = `
  :root { color: #e6edf3; background: #09111f; font-family: Inter, system-ui, sans-serif; }
  body { margin: 0; }
  main { max-width: 1100px; margin: auto; padding: 32px; }
  header { display: flex; justify-content: space-between; align-items: center; }
  h1, h2 { margin: 8px 0 16px; }
  .eyebrow { color: #56d364; text-transform: uppercase; letter-spacing: .16em; font-size: 12px; }
  .status { border: 1px solid #30363d; border-radius: 999px; padding: 8px 12px; color: #56d364; }
  .status.error { color: #ff7b72; }
  .metrics { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin: 24px 0; }
  .metrics article, .broker, .topic { background: #111b2b; border: 1px solid #263244; border-radius: 10px; }
  .metrics article { padding: 18px; }
  .metrics span { display: block; color: #8b949e; }
  .metrics strong { display: block; font-size: 32px; margin-top: 8px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
  .broker { padding: 16px; }
  .broker.controller { border-color: #56d364; }
  .topics { display: grid; gap: 12px; }
  .topic { padding: 16px; }
  .partitions { display: flex; flex-wrap: wrap; gap: 8px; }
  .partition { border: 1px solid #30363d; border-radius: 6px; padding: 8px; font-size: 13px; }
  .partition.warn { border-color: #e3b341; }
  .partition.offline { border-color: #ff7b72; }
  @media (max-width: 700px) { .metrics { grid-template-columns: repeat(2, 1fr); } main { padding: 16px; } }
`;
document.head.append(style);

async function refresh(): Promise<void> {
  const status = document.querySelector<HTMLDivElement>('#status')!;
  try {
    const [clusterResponse, topicsResponse] = await Promise.all([
      fetch('/api/cluster'),
      fetch('/api/topics'),
    ]);
    if (!clusterResponse.ok || !topicsResponse.ok) throw new Error('API unavailable');
    const cluster = (await clusterResponse.json()) as Cluster;
    const topics = (await topicsResponse.json()) as Topic[];

    document.querySelector('#broker-count')!.textContent = String(cluster.brokers.length);
    document.querySelector('#topic-count')!.textContent = String(topics.length);
    document.querySelector('#under-replicated')!.textContent = String(cluster.underReplicated);
    document.querySelector('#offline')!.textContent = String(cluster.offline);
    document.querySelector('#brokers')!.innerHTML = cluster.brokers
      .map(
        (broker) => `
          <article class="broker ${broker.brokerId === cluster.controllerId ? 'controller' : ''}">
            <strong>Broker ${broker.brokerId}</strong>
            ${broker.brokerId === cluster.controllerId ? '<div>Controller</div>' : ''}
            <div>${broker.host}:${broker.port}</div>
          </article>
        `,
      )
      .join('');
    document.querySelector('#topics')!.innerHTML = topics
      .map(
        (topic) => `
          <article class="topic">
            <strong>${topic.name}</strong>
            <div class="partitions">
              ${topic.partitions
                .map((partition) => {
                  const health =
                    partition.leader < 0
                      ? 'offline'
                      : partition.isr.length < partition.replicas.length
                        ? 'warn'
                        : '';
                  return `<div class="partition ${health}">
                    <strong>P${partition.partition}</strong> leader ${partition.leader}<br>
                    ISR ${partition.isr.join(', ') || 'none'}
                  </div>`;
                })
                .join('')}
            </div>
          </article>
        `,
      )
      .join('');
    status.textContent = 'Live';
    status.className = 'status';
  } catch {
    status.textContent = 'Disconnected';
    status.className = 'status error';
  }
}

void refresh();
setInterval(() => void refresh(), 2_000);
