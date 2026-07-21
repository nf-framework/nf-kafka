declare module '@nfjs/core' {
  export const config: Record<string, unknown>;

  export const api: {
    processHooks?: (
      hookName: string,
      manager: unknown,
      registry: unknown
    ) => void | Promise<void>;
  };
}

declare module '@nfjs/logger' {
  export interface NfjsKafkaLogger {
    log(
      level: 'error' | 'warn' | 'info' | 'debug',
      message: string,
      metadata?: unknown
    ): void;
    scope?(name: string): NfjsKafkaLogger;
  }

  export function getLogger(name: string): NfjsKafkaLogger;
}
