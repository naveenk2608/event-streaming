import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/storage';

describe('@tributary/storage', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/storage');
  });
});
