import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/protocol';

describe('@tributary/protocol', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/protocol');
  });
});
