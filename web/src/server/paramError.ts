/** A request parameter the API refuses (400, with the parameter's name; 404
 * when it names something that does not exist, e.g. an unknown player). */
export class ParamError extends Error {
  constructor(
    public param: string,
    message: string,
    public status: 400 | 404 = 400,
  ) {
    super(message);
  }
}
