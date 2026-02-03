import { WorkflowEntrypoint, WorkflowStep, WorkflowEvent } from "cloudflare:workers";

interface Env {
  DB: D1Database;
  OCTOPUS_API_KEY: string;
  ELECTRICITY_MPAN: string;
  ELECTRICITY_SERIAL: string;
  GAS_MPRN: string;
  GAS_SERIAL: string;
  OCTOPUS_WORKFLOW: Workflow;
}

type Params = {
  period_from?: string,
  period_to?: string,
  page_size?: number,
};

export class OctopusWorkflow extends WorkflowEntrypoint<Env> {
  async run(event: WorkflowEvent<Params>, step: WorkflowStep) {
    let period_from: Date | null = null;
    if (event.payload.period_from) {
      period_from = new Date(event.payload.period_from);
    }
    let period_to: Date | null = null;
    if (event.payload.period_to) {
      period_to = new Date(event.payload.period_to);
    }
    let page_size: number | null = null;
    if (event.payload.page_size !== null) {
      page_size = page_size;
    }

    const electricityData = await step.do("fetch electricity usage from octopus", 
      { retries: { limit: 5, delay: "1 minute", backoff: "exponential" } },
      async () => {
        return await this.fetchOctopusData(
          "electricity", 
          this.env.ELECTRICITY_MPAN, 
          this.env.ELECTRICITY_SERIAL,
          period_from,
          period_to,
          page_size,
        );
      }
    );

    const gasData = await step.do("fetch gas usage from octopus", 
      { retries: { limit: 5, delay: "1 minute", backoff: "exponential" } },
      async () => {
        return await this.fetchOctopusData(
          "gas", 
          this.env.GAS_MPRN, 
          this.env.GAS_SERIAL,
          period_from,
          period_to,
          page_size,
        );
      }
    );

    await step.do("save to d1", async () => {
      const upsert = this.env.OCTOPUS_D1.prepare(`
        INSERT INTO octopus_30m_data (fuel, start, consumption) 
        VALUES (?, ?, ?)
        ON CONFLICT(fuel, start) DO UPDATE SET 
          consumption = excluded.consumption
      `);

      const upserts = [
        ...electricityData.map((r: any) => upsert.bind("electricity", r.interval_start, r.consumption)),
        ...gasData.map((r: any) => upsert.bind("gas", r.interval_start, r.consumption))
      ];

      const batch_size = 100;
      let db_upserts = 0, db_batches = 0;
      for (let i = 0; i < upserts.length; i += batch_size) {
        const batch = upserts.slice(i, i + batch_size);
        await this.env.OCTOPUS_D1.batch(batch);
        db_upserts += batch.length;
        db_batches++;
      }

      return { db_upserts, db_batches };
    });
  }

  private async fetchOctopusData(type: string, mpan_mprn: string, serial: string, period_from: Date | null, period_to: Date | null, page_size: number | null) {
    let url = new URL(`https://api.octopus.energy/v1/${type}-meter-points/${mpan_mprn}/meters/${serial}/consumption/`);
    if (period_from !== null) {
      url.searchParams.set("period_from", period_from.toISOString());
    }
    if (period_to !== null) {
      url.searchParams.set("period_to", period_to.toISOString());
    }
    if (page_size !== null) {
      url.searchParams.set("page_size", page_size.toString());
    }

    let results = [];
    while (url) {
      const auth = btoa(`${this.env.OCTOPUS_API_KEY}:`);
      const resp = await fetch(url, {
        headers: { Authorization: `Basic ${auth}` },
      });

      if (!resp.ok) {
        throw new Error(`Octopus API Error: ${resp.status} ${resp.statusText}`);
      }

      const data = await resp.json();
      results.push(...data.results);
      url = data.next;
    }

    return results;
  }
}

export default {
  async scheduled(event: ScheduledEvent, env: Env, ctx: ExecutionContext) {
    await env.OCTOPUS_WORKFLOW.create();
  },
};