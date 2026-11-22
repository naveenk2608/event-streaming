import { describe, expect, it } from 'vitest';
import { packageName } from '@tributary/controller';

describe('@tributary/controller', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/controller');
  });
});
