import { describe, expect, it } from 'vitest';
import { isVectorSummary } from '../api/types';
import {
  formatCellText,
  formatDuration,
  formatRowKey,
  formatVectorPill,
  isLiveIncidentPhase,
  lineageUrl,
  shortId,
  tableRowUrl,
} from './format';

describe('format helpers', () => {
  it('detects and formats vector summary pills', () => {
    const v = { __retcon_vector__: true as const, length: 768, element_type: 'FLOAT32' };
    expect(isVectorSummary(v)).toBe(true);
    expect(formatVectorPill(v)).toBe('768d float32');
    expect(formatCellText(v)).toBe('768d float32');
    expect(isVectorSummary([1, 2, 3])).toBe(false);
    expect(isVectorSummary(null)).toBe(false);
  });

  it('formats JSON-array row keys cleanly', () => {
    expect(formatRowKey('["rec-123"]')).toBe('rec-123');
    expect(formatRowKey('["ent-1","42"]')).toBe('ent-1 / 42');
    expect(formatRowKey('raw-key')).toBe('raw-key');
  });

  it('shortens UUIDs and leaves short IDs intact', () => {
    expect(shortId('01234567-89ab-cdef-0123-456789abcdef')).toBe('01234567…cdef');
    expect(shortId('short')).toBe('short');
    expect(shortId(null)).toBe('—');
  });

  it('formats durations across units', () => {
    expect(formatDuration(0.25)).toBe('250ms');
    expect(formatDuration(3.4)).toBe('3.4s');
    expect(formatDuration(45)).toBe('45s');
    expect(formatDuration(125)).toBe('2m 5s');
    expect(formatDuration(3660)).toBe('1h 1m');
  });

  it('identifies live polling incident phases', () => {
    expect(isLiveIncidentPhase('FLAGGED')).toBe(true);
    expect(isLiveIncidentPhase('CONTAINING')).toBe(true);
    expect(isLiveIncidentPhase('RESOLVING')).toBe(true);
    expect(isLiveIncidentPhase('CONTAINED')).toBe(false);
    expect(isLiveIncidentPhase('REVIEW')).toBe(false);
    expect(isLiveIncidentPhase('RESOLVED')).toBe(false);
  });

  it('builds encoded table and lineage URLs', () => {
    expect(tableRowUrl('Records', '["r-1"]')).toBe('/tables?table=Records&row=%5B%22r-1%22%5D');
    expect(lineageUrl('step-1', 'upstream')).toBe('/lineage?step=step-1&direction=upstream');
  });
});
