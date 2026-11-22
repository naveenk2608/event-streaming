import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/common';

describe('@tributary/common', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/common');
  });
});
