export function sqlComment(source: string): boolean {
  const n = source.length;
  const letr = (d: number): boolean =>
    (d >= 65 && d <= 90) || (d >= 97 && d <= 122) || d === 95 || d >= 128;
  const id = (d: number): boolean => letr(d) || (d >= 48 && d <= 57) || d === 36;
  const ok = (i: number): boolean => i === 0 || !id(source.charCodeAt(i - 1));
  const str = (j: number, esc: boolean): number => {
    while (j < n) {
      const d = source.charCodeAt(j);
      if (esc && d === 92) j += 2;
      else if (d !== 39) j++;
      else if (source.charCodeAt(j + 1) === 39) j += 2;
      else return j + 1;
    }
    return n;
  };
  const dq = (j: number): number => {
    while (j < n) {
      if (source.charCodeAt(j) !== 34) j++;
      else if (source.charCodeAt(j + 1) === 34) j += 2;
      else return j + 1;
    }
    return n;
  };
  let i = 0;
  while (i < n) {
    const c = source.charCodeAt(i);
    if (c === 45 && source.charCodeAt(i + 1) === 45) return true;
    if (c === 47 && source.charCodeAt(i + 1) === 42) return true;
    if (c === 39) {
      i = str(i + 1, false);
      continue;
    }
    if (c === 34) {
      i = dq(i + 1);
      continue;
    }
    if ((c === 69 || c === 101) && ok(i) && source.charCodeAt(i + 1) === 39) {
      i = str(i + 2, true);
      continue;
    }
    if (
      (c === 85 || c === 117) &&
      ok(i) &&
      source.charCodeAt(i + 1) === 38 &&
      source.charCodeAt(i + 2) === 39
    ) {
      i = str(i + 3, false);
      continue;
    }
    if (
      (c === 66 || c === 98 || c === 88 || c === 120 || c === 78 || c === 110) &&
      ok(i) &&
      source.charCodeAt(i + 1) === 39
    ) {
      i = str(i + 2, false);
      continue;
    }
    if (c === 36 && ok(i)) {
      let j = i + 1;
      if (j < n && letr(source.charCodeAt(j))) {
        while (
          j < n &&
          (letr(source.charCodeAt(j)) || (source.charCodeAt(j) >= 48 && source.charCodeAt(j) <= 57))
        )
          j++;
      }
      if (j < n && source.charCodeAt(j) === 36) {
        const tag = source.slice(i, j + 1),
          e = source.indexOf(tag, j + 1);
        i = e < 0 ? n : e + tag.length;
        continue;
      }
    }
    i++;
  }
  return false;
}
