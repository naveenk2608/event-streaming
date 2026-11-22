import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/admin-api';

describe('@tributary/admin-api', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/admin-api');
  });
});
