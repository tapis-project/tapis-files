package edu.utexas.tacc.tapis.files.lib.models;

import edu.utexas.tacc.tapis.files.lib.utils.LibUtils;
import edu.utexas.tacc.tapis.shared.utils.TapisUtils;

import javax.validation.ValidationException;

public class HeaderByteRange
{
    private long startByte;
    private long count;

    public HeaderByteRange(String hparms)
    {
      try
      {
        String[] params = hparms.split(",");
        startByte = Long.parseLong(params[0]);
        count = Long.parseLong(params[1]);
        if ((startByte < 0) || (count < 0)) {
            throw new ValidationException(LibUtils.getMsg("FILES_RANGE1", hparms));
        }
      }
      catch (Exception ex) { throw new ValidationException(LibUtils.getMsg("FILES_RANGE2", hparms)); }
    }

  public long getStartByte() { return startByte; }
  public void setStartByte(long l) { startByte = l; }

  public long getCount() { return count; }
  public void setCount(long l) { count = l; }

  @Override
  public String toString() { return TapisUtils.toString(this); }
}
