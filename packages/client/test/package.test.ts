import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/client';

describe('@tributary/client', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/client');
  });
});
