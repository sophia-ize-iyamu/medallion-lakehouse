package lakehouse.winfs;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.DelegateToFileSystem;

/** The FileContext binding for WinLocalFileSystem, used by Delta's log store for file: paths. */
public class WinLocalFs extends DelegateToFileSystem {
  public WinLocalFs(URI uri, Configuration conf) throws IOException, URISyntaxException {
    super(uri, new WinLocalFileSystem(), conf, "file", false);
  }

  @Override
  public int getUriDefaultPort() {
    return -1;
  }

  @Override
  public boolean isValidName(String src) {
    return true;
  }
}
