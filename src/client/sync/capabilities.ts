import type { JoinMaterial } from "../../types.ts";

/** Resolve only the exact adjacent accepted predecessor, never a sparse archive's previous array entry. */
export function acceptedPredecessor(material: JoinMaterial): JoinMaterial | undefined {
  const candidates = (material.held_roots ?? []).filter((root) =>
    root.candidate_id === undefined && root.epoch === material.root_epoch - 1 &&
    (material.prev_root === undefined || root.key === material.prev_root)
  );
  if (!candidates.length) return undefined;
  const coordinates = new Set(candidates.map((root) => JSON.stringify([root.key, root.control_pk])));
  if (coordinates.size !== 1) return undefined;
  const root = candidates.find((root) => root.control_root !== undefined) ?? candidates[0];
  const {
    control_pk: _controlPk,
    control_root: _controlRoot,
    prev_root: _previous,
    refounder: _refounder,
    ...base
  } = material;
  return {
    ...base,
    community_root: root.key,
    root_epoch: root.epoch,
    ...(root.control_pk !== undefined ? { control_pk: root.control_pk } : {}),
    ...(root.control_root !== undefined ? { control_root: root.control_root } : {}),
    ...(root.prev_root !== undefined ? { prev_root: root.prev_root } : {}),
    ...(root.refounder !== undefined ? { refounder: root.refounder } : {}),
    held_roots: (material.held_roots ?? []).filter((held) => held !== root),
  };
}
