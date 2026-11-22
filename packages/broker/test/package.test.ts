import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/broker';

describe('@tributary/broker', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/broker');
  });
});
