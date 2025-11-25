export class SkipTaskError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'SkipTaskError'
  }
}