import { qrcode } from "@libs/qrcode";

/** Light modules of quiet zone around the code; scanners need a margin to find it. */
const MARGIN = 2;

/**
 * Render `text` as a QR code for a terminal, two modules per character cell using half blocks.
 * Colours are explicit (black on white) so the code scans on dark and light themes alike.
 */
export function renderQr(text: string): string {
  const matrix = qrcode(text, { output: "array" }) as boolean[][];
  const size = matrix.length + MARGIN * 2;
  const dark = (row: number, col: number) => matrix[row - MARGIN]?.[col - MARGIN] === true;
  const lines: string[] = [];
  for (let row = 0; row < size; row += 2) {
    let line = "";
    for (let col = 0; col < size; col++) {
      // Foreground paints the top module (▀), background the bottom one.
      const top = dark(row, col) ? 30 : 97;
      const bottom = dark(row + 1, col) && row + 1 < size ? 40 : 107;
      line += `\x1b[${top};${bottom}m▀`;
    }
    lines.push(line + "\x1b[0m");
  }
  return lines.join("\n");
}
