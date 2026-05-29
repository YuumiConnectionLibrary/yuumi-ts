import { StatusCode } from './types.js';

export class Diagnostic {
  static log(code: StatusCode, message: string): void {
    console.log(`[YUUMI][${code}] ${message}`);
  }

  static error(code: StatusCode, details: string): void {
    console.error(`[YUUMI_ERR][${code}] ${details}`);
  }

  static success(message: string): void {
    console.log(`[YUUMI][OK] ${message}`);
  }
}
