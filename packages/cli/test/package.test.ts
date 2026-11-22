import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/cli';

describe('@tributary/cli', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/cli');
  });
});
