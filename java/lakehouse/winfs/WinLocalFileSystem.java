package lakehouse.winfs;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * The local file system without the POSIX permission, owner and symlink calls that Hadoop runs through
 * winutils.exe on Windows. File data is read and written by RawLocalFileSystem unchanged.
 */
public class WinLocalFileSystem extends RawLocalFileSystem {
  private static final String OWNER = "owner";

  @Override
  public void setPermission(Path p, FsPermission permission) {
  }

  @Override
  public void setOwner(Path p, String user, String group) {
  }

  @Override
  public boolean supportsSymlinks() {
    return false;
  }

  @Override
  public FileStatus getFileLinkStatus(Path p) throws IOException {
    return getFileStatus(p);
  }

  @Override
  public FileStatus getFileStatus(Path p) throws IOException {
    File f = pathToFile(p);
    if (!f.exists()) {
      throw new FileNotFoundException("File " + p + " does not exist");
    }
    return status(f, makeQualified(p));
  }

  @Override
  public FileStatus[] listStatus(Path p) throws IOException {
    File f = pathToFile(p);
    if (!f.exists()) {
      throw new FileNotFoundException("File " + p + " does not exist");
    }
    if (!f.isDirectory()) {
      return new FileStatus[] {status(f, makeQualified(p))};
    }
    String[] names = f.list();
    if (names == null) {
      throw new IOException("Cannot list " + p);
    }
    List<FileStatus> out = new ArrayList<>();
    for (String n : names) {
      File c = new File(f, n);
      if (c.exists()) {
        out.add(status(c, makeQualified(new Path(p, n))));
      }
    }
    return out.toArray(new FileStatus[0]);
  }

  private FileStatus status(File f, Path qualified) {
    boolean dir = f.isDirectory();
    FsPermission perm = dir ? FsPermission.getDirDefault() : FsPermission.getFileDefault();
    return new FileStatus(dir ? 0 : f.length(), dir, 1, getDefaultBlockSize(qualified), f.lastModified(),
        f.lastModified(), perm, OWNER, OWNER, qualified);
  }
}
