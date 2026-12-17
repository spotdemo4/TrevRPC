export const repository = "https://trev.zip/llc/TrevRPC";
export const wiki = `${repository}/wiki`;

/** A page of the project wiki, whose source is in wiki/ of the repository. */
export function wikiPage(page: string, anchor?: string): string {
  return `${wiki}/${page}${anchor ? `#${anchor}` : ""}`;
}
