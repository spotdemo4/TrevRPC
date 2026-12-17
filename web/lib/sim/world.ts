import { Link, type LinkOptions } from "./link";

type Task = { at: number; order: number; run: () => void };

/**
 * A clock shared by a scene's links and the things it does on a schedule, such as a client
 * sending a message every so often. `advance` runs each task at its time, with every link moved on
 * to that time first, so what a task sends leaves when it should.
 */
export class World {
  now = 0;
  private readonly links: Link<never>[] = [];
  private tasks: Task[] = [];
  private order = 0;

  /** Makes a link that runs on this world's clock. */
  link<T = undefined>(options: LinkOptions<T>): Link<T> {
    const link = new Link<T>(options);
    link.now = this.now;
    this.links.push(link as unknown as Link<never>);
    return link;
  }

  /**
   * Runs `run` at `time`, or as soon as possible when that has passed, as it can have for a task
   * that a link's delivery callback schedules a moment ahead.
   */
  at(time: number, run: () => void): void {
    this.tasks.push({ at: time, order: this.order++, run });
    this.tasks.sort((a, b) => a.at - b.at || a.order - b.order);
  }

  /** Runs `run` `delay` seconds after `from`, which is now by default. */
  after(delay: number, run: () => void, from = this.now): void {
    this.at(from + delay, run);
  }

  /** Runs `run` every `interval` seconds, starting `start` seconds from now, until it returns false. */
  every(interval: number, run: () => boolean | void, start = 0): void {
    const tick = (time: number) => {
      this.at(time, () => {
        if (run() !== false) tick(time + interval);
      });
    };
    tick(this.now + start);
  }

  /** Moves the clock on by `dt` seconds. */
  advance(dt: number): void {
    const end = this.now + dt;
    for (let task = this.tasks[0]; task && task.at <= end; task = this.tasks[0]) {
      this.tasks.shift();
      this.moveTo(task.at);
      task.run();
    }
    this.moveTo(end);
  }

  /**
   * Moves every link on to `time` in step, one moment at a time, so that a message one link
   * delivers can be answered on another at the moment it arrives.
   */
  private moveTo(time: number) {
    if (time <= this.now) return;
    for (;;) {
      let next = Infinity;
      for (const link of this.links) next = Math.min(next, link.nextEventTime());
      if (next > time) break;
      this.now = Math.max(this.now, next);
      for (const link of this.links) link.setTime(next);
      for (const link of this.links) link.runDue();
    }
    for (const link of this.links) link.setTime(time);
    this.now = time;
  }
}
